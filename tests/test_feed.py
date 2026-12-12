"""Phase 03 integration tests: Redis timeline feed with batch hydration."""

from __future__ import annotations

import asyncpg
import httpx
import pytest
import redis.asyncio as redis
from conftest import create_user

from app.fanout_worker.worker import author_key, drain_once, timeline_key
from app.shared.config import get_settings
from app.shared.ulid_gen import ulid_timestamp_ms


async def follow(client: httpx.AsyncClient, follower: dict, followee: dict) -> None:
    response = await client.post(
        f"/users/{followee['id']}/follow", json={"follower_id": follower["id"]}
    )
    assert response.status_code == 200, response.text


async def post(client: httpx.AsyncClient, author: dict, body: str) -> dict:
    response = await client.post("/posts", json={"author_id": author["id"], "body": body})
    assert response.status_code == 201, response.text
    return response.json()


async def fanout(db: asyncpg.Connection, kv: redis.Redis) -> int:
    """Drain the post stream the way the worker does in production."""
    return await drain_once(db, kv)


async def test_feed_contains_only_followed_authors(
    client: httpx.AsyncClient, db: asyncpg.Connection, kv: redis.Redis
) -> None:
    viewer = await create_user(client, "viewer")
    author = await create_user(client, "author")
    stranger = await create_user(client, "stranger")
    await follow(client, viewer, author)
    await post(client, author, "followed post")
    await post(client, stranger, "stranger post")
    await fanout(db, kv)

    response = await client.get("/feed", params={"viewer_id": viewer["id"]})

    assert response.status_code == 200
    body = response.json()
    assert [item["body"] for item in body["items"]] == ["followed post"]
    assert body["items"][0]["author"] == {
        "id": author["id"],
        "handle": "author",
        "display_name": "Author",
    }
    assert body["next_cursor"] is None
    assert response.headers["X-Feed-Source"] == "redis"


async def test_feed_is_ordered_newest_first(
    client: httpx.AsyncClient, db: asyncpg.Connection, kv: redis.Redis
) -> None:
    viewer = await create_user(client, "viewer")
    author = await create_user(client, "author")
    await follow(client, viewer, author)
    created = [await post(client, author, f"post {n}") for n in range(3)]
    await fanout(db, kv)

    response = await client.get("/feed", params={"viewer_id": viewer["id"]})
    items = response.json()["items"]

    ids = [item["id"] for item in items]
    assert ids == sorted(ids, reverse=True)
    assert set(ids) == {row["id"] for row in created}


async def test_feed_keyset_pagination_has_no_gaps_or_duplicates(
    client: httpx.AsyncClient, db: asyncpg.Connection, kv: redis.Redis
) -> None:
    viewer = await create_user(client, "viewer")
    author = await create_user(client, "author")
    await follow(client, viewer, author)
    created = {(await post(client, author, f"post {n}"))["id"] for n in range(5)}
    await fanout(db, kv)

    seen: list[str] = []
    cursor = None
    for _ in range(10):
        params = {"viewer_id": viewer["id"], "limit": 2}
        if cursor:
            params["cursor"] = cursor
        page = (await client.get("/feed", params=params)).json()
        assert len(page["items"]) <= 2
        seen.extend(item["id"] for item in page["items"])
        cursor = page["next_cursor"]
        if cursor is None:
            break

    assert cursor is None, "pagination must terminate"
    assert len(seen) == len(set(seen)), "a post must not appear on two pages"
    assert set(seen) == created


async def test_feed_hides_soft_deleted_posts(
    client: httpx.AsyncClient, db: asyncpg.Connection, kv: redis.Redis
) -> None:
    viewer = await create_user(client, "viewer")
    author = await create_user(client, "author")
    await follow(client, viewer, author)
    kept = await post(client, author, "kept")
    removed = await post(client, author, "removed")
    await fanout(db, kv)
    assert (await client.delete(f"/posts/{removed['id']}")).status_code == 204

    response = await client.get("/feed", params={"viewer_id": viewer["id"]})

    assert [item["id"] for item in response.json()["items"]] == [kept["id"]]


async def test_feed_hides_posts_deleted_from_the_postgres_row(
    client: httpx.AsyncClient, db: asyncpg.Connection, kv: redis.Redis
) -> None:
    viewer = await create_user(client, "viewer")
    author = await create_user(client, "author")
    await follow(client, viewer, author)
    await post(client, author, "gone")
    await fanout(db, kv)
    # Only Postgres is updated: the timeline entry still points at the post.
    await db.execute("UPDATE posts SET deleted_at = NOW()")

    response = await client.get("/feed", params={"viewer_id": viewer["id"]})

    assert response.json()["items"] == []


async def test_feed_for_unknown_viewer_is_empty(client: httpx.AsyncClient) -> None:
    response = await client.get("/feed", params={"viewer_id": "01UNKNOWN"})

    assert response.status_code == 200
    assert response.json() == {"items": [], "next_cursor": None}


@pytest.mark.parametrize("path", ["/feed", "/users/NOPE/follow"])
async def test_response_headers_are_always_present(
    client: httpx.AsyncClient, path: str
) -> None:
    response = await client.get(path, params={"viewer_id": "x"})

    assert "X-Response-Time-Ms" in response.headers
    assert float(response.headers["X-Response-Time-Ms"]) >= 0
    assert "X-DB-Queries" in response.headers


async def test_feed_reports_cold_then_warm_query_counts(
    client: httpx.AsyncClient, db: asyncpg.Connection, kv: redis.Redis
) -> None:
    viewer = await create_user(client, "viewer")
    author = await create_user(client, "author")
    await follow(client, viewer, author)
    await post(client, author, "cache warming")
    await fanout(db, kv)

    cold = await client.get("/feed", params={"viewer_id": viewer["id"]})
    warm = await client.get("/feed", params={"viewer_id": viewer["id"]})

    # Phase 04: celebrity followees, then Phase 05: posts and authors on miss.
    assert cold.headers["X-DB-Queries"] == "3"
    # Phase 05: everything hydrated is served from the Redis payload cache.
    assert warm.headers["X-DB-Queries"] == "1"


async def _make_celebrity(client: httpx.AsyncClient, db: asyncpg.Connection) -> dict:
    """A user whose stored follower_count is at the fanout cutoff."""
    celebrity = await create_user(client, "celebrity")
    await db.execute(
        "UPDATE users SET follower_count = $1 WHERE id = $2",
        get_settings().fanout_threshold,
        celebrity["id"],
    )
    return celebrity


async def test_celebrity_posts_are_merged_into_the_feed_at_read_time(
    client: httpx.AsyncClient, db: asyncpg.Connection, kv: redis.Redis
) -> None:
    viewer = await create_user(client, "viewer")
    author = await create_user(client, "author")
    celebrity = await _make_celebrity(client, db)
    await follow(client, viewer, author)
    await follow(client, viewer, celebrity)

    ordinary = await post(client, author, "ordinary post")
    viral = await post(client, celebrity, "viral post")
    await fanout(db, kv)

    # The worker never pushed the celebrity post to the viewer's timeline.
    assert await kv.zscore(timeline_key(viewer["id"]), viral["id"]) is None
    assert await kv.zscore(timeline_key(viewer["id"]), ordinary["id"]) is not None
    assert await kv.zscore(author_key(celebrity["id"]), viral["id"]) is not None

    response = await client.get("/feed", params={"viewer_id": viewer["id"]})

    assert response.status_code == 200
    items = response.json()["items"]
    assert {item["id"] for item in items} == {ordinary["id"], viral["id"]}
    ids = [item["id"] for item in items]
    assert ids == sorted(ids, reverse=True)
    assert response.headers["X-Feed-Source"] == "redis"


async def test_hybrid_feed_deduplicates_a_legacy_pushed_celebrity_post(
    client: httpx.AsyncClient, db: asyncpg.Connection, kv: redis.Redis
) -> None:
    viewer = await create_user(client, "viewer")
    celebrity = await _make_celebrity(client, db)
    await follow(client, viewer, celebrity)
    viral = await post(client, celebrity, "already pushed")
    await fanout(db, kv)

    # Simulate a timeline built before the Phase 04 cutover: the celebrity post
    # is pre-pushed *and* present in author_posts.
    await kv.zadd(
        timeline_key(viewer["id"]), {viral["id"]: ulid_timestamp_ms(viral["id"])}
    )

    response = await client.get("/feed", params={"viewer_id": viewer["id"]})

    items = response.json()["items"]
    assert [item["id"] for item in items] == [viral["id"]]


async def test_hybrid_feed_pagination_merges_celebrity_and_timeline_pages(
    client: httpx.AsyncClient, db: asyncpg.Connection, kv: redis.Redis
) -> None:
    viewer = await create_user(client, "viewer")
    author = await create_user(client, "author")
    celebrity = await _make_celebrity(client, db)
    await follow(client, viewer, author)
    await follow(client, viewer, celebrity)

    created = {(await post(client, author, f"ordinary {n}"))["id"] for n in range(4)}
    created |= {(await post(client, celebrity, f"viral {n}"))["id"] for n in range(3)}
    await fanout(db, kv)

    seen: list[str] = []
    cursor = None
    for _ in range(10):
        params = {"viewer_id": viewer["id"], "limit": 2}
        if cursor:
            params["cursor"] = cursor
        page = (await client.get("/feed", params=params)).json()
        seen.extend(item["id"] for item in page["items"])
        cursor = page["next_cursor"]
        if cursor is None:
            break

    assert cursor is None, "pagination must terminate"
    assert len(seen) == len(set(seen)), "a post must not appear on two pages"
    assert set(seen) == created


@pytest.mark.parametrize("limit", [0, 101])
async def test_feed_limit_is_validated(client: httpx.AsyncClient, limit: int) -> None:
    response = await client.get("/feed", params={"viewer_id": "x", "limit": limit})

    assert response.status_code == 422
