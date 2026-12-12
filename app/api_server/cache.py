"""Phase 05: Redis hydration cache and stampede protection.

Hydrated payloads are cached as JSON strings with a five minute TTL:

- ``post:<post_id>`` -> ``{id, author_id, body, created_at}``
- ``user:<user_id>`` -> ``{id, handle, display_name}``

A feed page reads both caches with two Redis ``MGET`` round trips and only falls
back to Postgres for the ids that missed. Misses go through ``Singleflight``,
keyed by the sorted set of missing ids: under a viral post hundreds of readers
miss the same id at once, so exactly one hydration query runs while the rest
await its future.
"""

from __future__ import annotations

import json
from typing import Any

import asyncpg
import redis.asyncio as redis

from app.shared.config import get_settings
from app.shared.singleflight import Singleflight

POSTS_SQL = """
SELECT id, author_id, body, created_at
  FROM posts
 WHERE id = ANY($1::text[])
   AND deleted_at IS NULL
"""

USERS_SQL = """
SELECT id, handle, display_name
  FROM users
 WHERE id = ANY($1::text[])
"""

# Shared by this process's request handlers; see Singleflight.
flights = Singleflight()


def post_key(post_id: str) -> str:
    return f"post:{post_id}"


def user_key(user_id: str) -> str:
    return f"user:{user_id}"


async def _read_many(kv: redis.Redis, keys: list[str]) -> list[dict[str, Any] | None]:
    if not keys:
        return []
    values = await kv.mget(keys)
    return [json.loads(value) if value else None for value in values]


async def _write_many(
    kv: redis.Redis, pairs: dict[str, dict[str, Any]], ttl: int
) -> None:
    if not pairs:
        return
    pipe = kv.pipeline(transaction=False)
    for key, payload in pairs.items():
        pipe.set(key, json.dumps(payload, separators=(",", ":")), ex=ttl)
    await pipe.execute()


async def _load_posts(
    pool: asyncpg.Pool, kv: redis.Redis, post_ids: list[str]
) -> dict[str, dict[str, Any]]:
    """The single database query a stampede of readers is collapsed into."""
    rows = await pool.fetch(POSTS_SQL, post_ids)
    payloads = {
        row["id"]: {
            "id": row["id"],
            "author_id": row["author_id"],
            "body": row["body"],
            "created_at": row["created_at"].isoformat(),
        }
        for row in rows
    }
    await _write_many(
        kv,
        {post_key(post_id): payload for post_id, payload in payloads.items()},
        get_settings().cache_ttl_seconds,
    )
    return payloads


async def _load_users(
    pool: asyncpg.Pool, kv: redis.Redis, user_ids: list[str]
) -> dict[str, dict[str, Any]]:
    rows = await pool.fetch(USERS_SQL, user_ids)
    payloads = {
        row["id"]: {
            "id": row["id"],
            "handle": row["handle"],
            "display_name": row["display_name"],
        }
        for row in rows
    }
    await _write_many(
        kv,
        {user_key(user_id): payload for user_id, payload in payloads.items()},
        get_settings().cache_ttl_seconds,
    )
    return payloads


async def hydrate_posts(
    pool: asyncpg.Pool, kv: redis.Redis, post_ids: list[str]
) -> dict[str, dict[str, Any]]:
    """Return non-deleted post payloads by id, cache-first and stampede-safe."""
    wanted = list(dict.fromkeys(post_ids))
    if not wanted:
        return {}

    cached = await _read_many(kv, [post_key(post_id) for post_id in wanted])
    found = {payload["id"]: payload for payload in cached if payload is not None}
    missing = [post_id for post_id in wanted if post_id not in found]
    if missing:
        # One key per missing-id set, so concurrent readers of the same page
        # share a single query. Note that overlapping-but-different sets do not
        # coalesce; that keeps the mechanism dead simple at a tiny cost.
        key = "posts:" + ",".join(sorted(missing))
        found.update(await flights.do(key, lambda: _load_posts(pool, kv, missing)))
    return found


async def hydrate_users(
    pool: asyncpg.Pool, kv: redis.Redis, user_ids: list[str]
) -> dict[str, dict[str, Any]]:
    """Return author payloads by id, cache-first and stampede-safe."""
    wanted = list(dict.fromkeys(user_ids))
    if not wanted:
        return {}

    cached = await _read_many(kv, [user_key(user_id) for user_id in wanted])
    found = {payload["id"]: payload for payload in cached if payload is not None}
    missing = [user_id for user_id in wanted if user_id not in found]
    if missing:
        key = "users:" + ",".join(sorted(missing))
        found.update(await flights.do(key, lambda: _load_users(pool, kv, missing)))
    return found
