"""Phase 05 tests: payload caching and singleflight stampede protection."""

from __future__ import annotations

import asyncio
import json

import asyncpg
import httpx
import pytest
import redis.asyncio as redis
from conftest import create_user

from app.api_server.cache import post_key, user_key
from app.fanout_worker.worker import drain_once
from app.shared.config import get_settings
from app.shared.db import get_pool
from app.shared.singleflight import Singleflight


async def follow(client: httpx.AsyncClient, follower: dict, followee: dict) -> None:
    response = await client.post(
        f"/users/{followee['id']}/follow", json={"follower_id": follower["id"]}
    )
    assert response.status_code == 200, response.text


async def post(client: httpx.AsyncClient, author: dict, body: str) -> dict:
    response = await client.post("/posts", json={"author_id": author["id"], "body": body})
    assert response.status_code == 201, response.text
    return response.json()


# --------------------------------------------------------------------- singleflight


async def test_singleflight_runs_one_loader_for_concurrent_callers() -> None:
    flights = Singleflight()
    calls = 0

    async def loader() -> str:
        nonlocal calls
        calls += 1
        await asyncio.sleep(0.05)
        return "payload"

    results = await asyncio.gather(*(flights.do("k", loader) for _ in range(50)))

    assert calls == 1, "concurrent callers must share one execution"
    assert results == ["payload"] * 50
    assert flights.inflight == 0


async def test_singleflight_retries_after_a_failure() -> None:
    flights = Singleflight()
    calls = 0

    async def loader() -> str:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError("boom")
        return "ok"

    with pytest.raises(RuntimeError):
        await flights.do("k", loader)

    assert flights.inflight == 0, "a failed flight must not poison the key"
    assert await flights.do("k", loader) == "ok"
    assert calls == 2


# ---------------------------------------------------------------------------- cache


async def test_warm_feed_serves_payloads_from_redis(
    client: httpx.AsyncClient, db: asyncpg.Connection, kv: redis.Redis
) -> None:
    viewer = await create_user(client, "viewer")
    author = await create_user(client, "author")
    await follow(client, viewer, author)
    created = await post(client, author, "cache me")
    await drain_once(db, kv)

    cold = await client.get("/feed", params={"viewer_id": viewer["id"]})

    assert cold.headers["X-DB-Queries"] == "3"
    cached_post = json.loads(await kv.get(post_key(created["id"])))
    assert cached_post["body"] == "cache me"
    assert cached_post["author_id"] == author["id"]
    ttl = await kv.ttl(post_key(created["id"]))
    assert 0 < ttl <= get_settings().cache_ttl_seconds
    assert await kv.exists(user_key(author["id"])) == 1

    warm = await client.get("/feed", params={"viewer_id": viewer["id"]})

    assert warm.headers["X-DB-Queries"] == "1"
    assert warm.json() == cold.json()


async def test_concurrent_uncached_reads_run_one_postgres_query(
    client: httpx.AsyncClient,
    db: asyncpg.Connection,
    kv: redis.Redis,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    viewer = await create_user(client, "viewer")
    author = await create_user(client, "author")
    await follow(client, viewer, author)
    created = await post(client, author, "viral post")
    await drain_once(db, kv)

    pool = get_pool()
    original = type(pool).fetch
    post_queries = 0

    async def counting_fetch(self, query: str, *args, **kwargs):
        nonlocal post_queries
        if "FROM posts" in query:
            post_queries += 1
        return await original(self, query, *args, **kwargs)

    monkeypatch.setattr(type(pool), "fetch", counting_fetch)

    responses = await asyncio.gather(
        *(
            client.get("/feed", params={"viewer_id": viewer["id"]})
            for _ in range(200)
        )
    )

    assert post_queries == 1, "200 concurrent misses must collapse into one query"
    assert {response.status_code for response in responses} == {200}
    for response in responses:
        assert [item["id"] for item in response.json()["items"]] == [created["id"]]


async def test_delete_invalidates_the_cached_post_and_author(
    client: httpx.AsyncClient, db: asyncpg.Connection, kv: redis.Redis
) -> None:
    viewer = await create_user(client, "viewer")
    author = await create_user(client, "author")
    await follow(client, viewer, author)
    created = await post(client, author, "to be deleted")
    await drain_once(db, kv)

    await client.get("/feed", params={"viewer_id": viewer["id"]})
    assert await kv.exists(post_key(created["id"])) == 1

    assert (await client.delete(f"/posts/{created['id']}")).status_code == 204

    assert await kv.exists(post_key(created["id"])) == 0
    assert await kv.exists(user_key(author["id"])) == 0
    feed = await client.get("/feed", params={"viewer_id": viewer["id"]})
    assert feed.json()["items"] == []


async def test_soft_deleted_posts_are_not_cached(
    client: httpx.AsyncClient, db: asyncpg.Connection, kv: redis.Redis
) -> None:
    viewer = await create_user(client, "viewer")
    author = await create_user(client, "author")
    await follow(client, viewer, author)
    created = await post(client, author, "gone")
    await drain_once(db, kv)
    await db.execute("UPDATE posts SET deleted_at = NOW() WHERE id = $1", created["id"])

    response = await client.get("/feed", params={"viewer_id": viewer["id"]})

    assert response.json()["items"] == []
    assert await kv.exists(post_key(created["id"])) == 0
