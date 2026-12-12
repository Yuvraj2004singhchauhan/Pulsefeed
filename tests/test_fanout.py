"""Phase 03 tests: stream consumption, pipelined fanout, trim, and recovery."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import asyncpg
import httpx
import pytest
import redis.asyncio as redis
from conftest import create_user

from app.fanout_worker.worker import (
    author_key,
    claim_stale,
    drain_once,
    ensure_group,
    fanout_post,
    process_entry,
    timeline_key,
)
from app.shared.config import get_settings
from app.shared.ulid_gen import new_ulid, ulid_from_datetime, ulid_timestamp_ms


async def create_post(client: httpx.AsyncClient, author: dict, body: str = "hello") -> dict:
    response = await client.post("/posts", json={"author_id": author["id"], "body": body})
    assert response.status_code == 201, response.text
    return response.json()


async def test_create_post_publishes_a_stream_event(
    client: httpx.AsyncClient, db: asyncpg.Connection, kv: redis.Redis
) -> None:
    author = await create_user(client, "author")
    post = await create_post(client, author)

    entries = await kv.xrange(get_settings().post_stream)
    assert len(entries) == 1
    _, fields = entries[0]
    assert fields == {"post_id": post["id"], "author_id": author["id"]}


async def test_fanout_writes_author_key_and_follower_timelines(
    client: httpx.AsyncClient, db: asyncpg.Connection, kv: redis.Redis
) -> None:
    author = await create_user(client, "author")
    followers = [await create_user(client, f"follower{n}") for n in range(3)]
    for follower in followers:
        assert (
            await client.post(
                f"/users/{author['id']}/follow", json={"follower_id": follower["id"]}
            )
        ).status_code == 200
    post = await create_post(client, author)

    assert await drain_once(db, kv) == 1

    score = ulid_timestamp_ms(post["id"])
    assert await kv.zscore(author_key(author["id"]), post["id"]) == float(score)
    for follower in followers:
        assert await kv.zscore(timeline_key(follower["id"]), post["id"]) == float(score)
    # Every entry was acknowledged once fanned out.
    pending = await kv.xpending(get_settings().post_stream, get_settings().fanout_group)
    assert pending["pending"] == 0


async def test_fanout_pages_through_followers_in_batches(
    client: httpx.AsyncClient, db: asyncpg.Connection, kv: redis.Redis
) -> None:
    author = await create_user(client, "author")
    count = get_settings().follow_page_size + 5  # forces a second page
    followers = [(new_ulid(), f"bulk_{index}") for index in range(count)]
    await db.copy_records_to_table(
        "users",
        records=[(user_id, handle, handle) for user_id, handle in followers],
        columns=["id", "handle", "display_name"],
    )
    await db.copy_records_to_table(
        "follows",
        records=[(user_id, author["id"]) for user_id, _ in followers],
        columns=["follower_id", "followee_id"],
    )
    post_id = new_ulid()

    written = await fanout_post(db, kv, post_id, author["id"])

    assert written == count
    for user_id, _ in followers:
        assert await kv.zscore(timeline_key(user_id), post_id) is not None


async def test_fanout_trims_timeline_to_max_length(
    client: httpx.AsyncClient, db: asyncpg.Connection, kv: redis.Redis
) -> None:
    author = await create_user(client, "author")
    viewer = await create_user(client, "viewer")
    assert (
        await client.post(f"/users/{author['id']}/follow", json={"follower_id": viewer["id"]})
    ).status_code == 200
    key = timeline_key(viewer["id"])
    base = datetime.now(timezone.utc)
    posts = [ulid_from_datetime(base + timedelta(seconds=n)) for n in range(4)]

    for post_id in posts[:3]:
        await fanout_post(db, kv, post_id, author["id"], max_length=3)
    assert await kv.zcard(key) == 3

    newest = posts[-1]
    await fanout_post(db, kv, newest, author["id"], max_length=3)

    members = await kv.zrange(key, 0, -1)
    assert len(members) == 3
    assert members[-1] == newest
    assert await kv.zscore(key, members[0]) < await kv.zscore(key, newest)


async def test_fanout_replay_is_idempotent(
    client: httpx.AsyncClient, db: asyncpg.Connection, kv: redis.Redis
) -> None:
    author = await create_user(client, "author")
    viewer = await create_user(client, "viewer")
    await client.post(f"/users/{author['id']}/follow", json={"follower_id": viewer["id"]})
    post = await create_post(client, author)

    await fanout_post(db, kv, post["id"], author["id"])
    await fanout_post(db, kv, post["id"], author["id"])

    assert await kv.zcard(timeline_key(viewer["id"])) == 1
    assert await kv.zcard(author_key(author["id"])) == 1


async def test_pending_entry_is_reclaimed_and_acked_after_a_crash(
    client: httpx.AsyncClient, db: asyncpg.Connection, kv: redis.Redis
) -> None:
    author = await create_user(client, "author")
    viewer = await create_user(client, "viewer")
    await client.post(f"/users/{author['id']}/follow", json={"follower_id": viewer["id"]})
    post = await create_post(client, author)
    stream = get_settings().post_stream
    group = get_settings().fanout_group

    # A worker reads the entry and dies before acking it: it stays pending.
    await ensure_group(kv)
    await kv.xreadgroup(group, "crashed-worker", {stream: ">"}, count=10)
    assert (await kv.xpending(stream, group))["pending"] == 1
    assert await kv.zcard(timeline_key(viewer["id"])) == 0

    # A live worker claims the idle entry and replays it exactly once.
    assert await claim_stale(db, kv, "survivor", min_idle_ms=0) == 1

    assert await kv.zscore(timeline_key(viewer["id"]), post["id"]) is not None
    assert (await kv.xpending(stream, group))["pending"] == 0


async def test_celebrity_fanout_writes_only_the_author_key(
    client: httpx.AsyncClient, db: asyncpg.Connection, kv: redis.Redis
) -> None:
    author = await create_user(client, "author")
    viewer = await create_user(client, "viewer")
    await client.post(f"/users/{author['id']}/follow", json={"follower_id": viewer["id"]})
    await db.execute(
        "UPDATE users SET follower_count = $1 WHERE id = $2",
        get_settings().fanout_threshold,
        author["id"],
    )
    post = await create_post(client, author)

    assert await drain_once(db, kv) == 1

    # Phase 04 cutover: zero follower writes, the post is merged at read time.
    assert await kv.zcard(timeline_key(viewer["id"])) == 0
    assert await kv.zscore(
        author_key(author["id"]), post["id"]
    ) == float(ulid_timestamp_ms(post["id"]))
    pending = await kv.xpending(get_settings().post_stream, get_settings().fanout_group)
    assert pending["pending"] == 0


async def test_malformed_entry_is_rejected(
    client: httpx.AsyncClient, db: asyncpg.Connection, kv: redis.Redis
) -> None:
    with pytest.raises(ValueError):
        await process_entry(db, kv, "0-0", {"post_id": new_ulid()})
