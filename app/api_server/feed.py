"""Hybrid timeline feed (Phase 04) with a PostgreSQL fallback (Phase 07).

Ordinary posts are pre-pushed into ``timeline:<viewer_id>`` by the fanout worker.
Celebrity posts (authors at or above ``fanout_threshold`` followers) are never
pushed: the worker only keeps them in ``author_posts:<author_id>``. ``GET /feed``
therefore reads the viewer's pre-pushed ids, fetches the newest ids of every
celebrity the viewer follows, and merges all the sorted id lists in memory with
``heapq.merge``. The result is deduplicated and sliced before hydration.

Phase 05 adds the Redis payload cache in ``app.api_server.cache``: post bodies
and author cards are read from ``post:<id>`` / ``user:<id>`` and only the misses
reach Postgres, coalesced through a singleflight so a cold viral post costs one
query no matter how many readers arrive at once. A warm page therefore costs a
single Postgres query (the viewer's celebrity followees); a cold one costs three
(celebrity followees, posts, authors).

Phase 07 wraps every Redis read above in an async circuit breaker. If Redis
raises a connection or timeout error three times within ten seconds the breaker
opens for fifteen seconds. While it is open, and for any request whose Redis
call fails, the handler serves the Phase 02 keyset-paginated JOIN straight from
Postgres and marks the response ``X-Feed-Source: postgres-fallback``. After the
cooldown a single probe decides whether traffic returns to Redis.

Page boundaries remain keyset positions in both paths (sorted-set score = ULID
millisecond timestamp, member = post id in Redis; ``posts.id`` in SQL), so no
page ever shifts under concurrent writes and both sources page identically.
"""

from __future__ import annotations

import asyncio
import heapq

import asyncpg
import redis.asyncio as redis
from fastapi import APIRouter, Depends, HTTPException, Query, Response, status

from app.api_server.auth import optional_user_id
from app.api_server.cache import hydrate_posts, hydrate_users
from app.api_server.deps import get_db, get_redis
from app.api_server.schemas import FeedAuthor, FeedItem, FeedPage
from app.fanout_worker.worker import author_key, timeline_key
from app.shared.circuit_breaker import CircuitBreaker, is_transport_error
from app.shared.config import get_settings
from app.shared.logger import get_logger
from app.shared.ratelimit import rate_limit
from app.shared.ulid_gen import ulid_timestamp_ms

router = APIRouter(prefix="/feed", tags=["feed"])
logger = get_logger(__name__)

# The viewer's celebrity followees: their posts are merged at read time.
CELEBRITY_FOLLOWEES_SQL = """
SELECT u.id
  FROM follows f
  JOIN users u ON u.id = f.followee_id
 WHERE f.follower_id = $1
   AND u.follower_count >= $2
 ORDER BY u.id
"""

# Phase 02 query, reused verbatim by the Phase 07 fallback: the covering index
# on follows drives the join and posts.id is both the cursor and the sort key.
FEED_FALLBACK_SQL = """
SELECT p.id, p.author_id, p.body, p.created_at,
       u.handle       AS author_handle,
       u.display_name AS author_display_name
  FROM follows f
  JOIN posts p ON p.author_id = f.followee_id
  JOIN users u ON u.id = p.author_id
 WHERE f.follower_id = $1
   AND p.deleted_at IS NULL
   AND ($2::text IS NULL OR p.id < $2)
 ORDER BY p.id DESC
 LIMIT $3
"""

# One breaker per API process, shared by every request on the event loop.
_settings = get_settings()
redis_breaker = CircuitBreaker(
    "redis-feed",
    failure_threshold=_settings.circuit_breaker_failure_threshold,
    window_seconds=_settings.circuit_breaker_window_seconds,
    cooldown_seconds=_settings.circuit_breaker_cooldown_seconds,
)


async def _timeline_ids(
    kv: redis.Redis, viewer_id: str, limit: int, cursor: str | None
) -> list[str]:
    """Read up to ``limit + 1`` post ids strictly older than ``cursor``."""
    key = timeline_key(viewer_id)
    if cursor is None:
        return await kv.zrevrange(key, 0, limit)

    # Same-millisecond posts share a score and Redis orders equal scores by
    # member, so the inclusive score bound can return ids newer than the cursor;
    # they are filtered out below.
    max_score = ulid_timestamp_ms(cursor)
    collected: list[str] = []
    start = 0
    while len(collected) <= limit:
        batch = await kv.zrevrangebyscore(
            key, max_score, "-inf", start=start, num=limit + 1
        )
        if not batch:
            break
        for post_id in batch:
            if post_id < cursor:
                collected.append(post_id)
                if len(collected) > limit:
                    break
        start += len(batch)
        if len(batch) < limit + 1:
            break
    return collected


async def _celebrity_followees(pool: asyncpg.Pool, viewer_id: str) -> list[str]:
    """Ids of the accounts the viewer follows that are over the fanout cutoff."""
    rows = await pool.fetch(
        CELEBRITY_FOLLOWEES_SQL, viewer_id, get_settings().fanout_threshold
    )
    return [row["id"] for row in rows]


async def _celebrity_ids(
    kv: redis.Redis, celebrity_ids: list[str], limit: int, cursor: str | None
) -> list[list[str]]:
    """Read up to ``limit + 1`` newest ids from every celebrity's author key."""
    if not celebrity_ids:
        return []

    pipe = kv.pipeline(transaction=False)
    for celebrity_id in celebrity_ids:
        key = author_key(celebrity_id)
        if cursor is None:
            pipe.zrevrange(key, 0, limit)
        else:
            # Window may include same-millisecond ids at or newer than the
            # cursor; the merge below drops anything not strictly older.
            pipe.zrevrangebyscore(
                key, ulid_timestamp_ms(cursor), "-inf", start=0, num=limit + 1
            )
    return await pipe.execute()


def _merge_ids(
    sources: list[list[str]], cursor: str | None, limit: int
) -> list[str]:
    """Merge descending id lists, deduplicate, and take ``limit + 1`` ids."""
    merged: list[str] = []
    seen: set[str] = set()
    for post_id in heapq.merge(*sources, reverse=True):
        if cursor is not None and post_id >= cursor:
            continue
        if post_id in seen:
            continue
        seen.add(post_id)
        merged.append(post_id)
        if len(merged) > limit:
            break
    return merged


def _items_from_payloads(
    post_ids: list[str], posts: dict, authors: dict
) -> list[FeedItem]:
    """Render hydrated payloads in ``post_ids`` order, skipping vanished rows."""
    items: list[FeedItem] = []
    for post_id in post_ids:
        post = posts.get(post_id)
        if post is None:  # soft-deleted since it was written
            continue
        author = authors.get(post["author_id"])
        if author is None:  # author row vanished; nothing to render
            continue
        items.append(
            FeedItem(
                id=post["id"],
                author_id=post["author_id"],
                body=post["body"],
                created_at=post["created_at"],
                author=FeedAuthor(**author),
            )
        )
    return items


async def _redis_page(
    pool: asyncpg.Pool, kv: redis.Redis, viewer_id: str, limit: int, cursor: str | None
) -> tuple[list[FeedItem], str | None]:
    """Timeline + celebrity merge + cached hydration (Phases 03-05)."""
    # The viewer's timeline and celebrity followees are independent: overlap them.
    timeline_ids, celebrities = await asyncio.gather(
        _timeline_ids(kv, viewer_id, limit, cursor),
        _celebrity_followees(pool, viewer_id),
    )
    celebrity_ids = await _celebrity_ids(kv, celebrities, limit, cursor)
    merged_ids = _merge_ids([timeline_ids, *celebrity_ids], cursor, limit)
    post_ids = merged_ids[:limit]

    posts = await hydrate_posts(pool, kv, post_ids)
    authors = await hydrate_users(
        pool, kv, [post["author_id"] for post in posts.values()]
    )

    # A full page with a spare id behind it means there is a next page.
    next_cursor = merged_ids[limit - 1] if len(merged_ids) > limit else None
    return _items_from_payloads(post_ids, posts, authors), next_cursor


async def _postgres_page(
    pool: asyncpg.Pool, viewer_id: str, limit: int, cursor: str | None
) -> tuple[list[FeedItem], str | None]:
    """Phase 02 keyset JOIN: one query, no Redis, no cache."""
    rows = await pool.fetch(FEED_FALLBACK_SQL, viewer_id, cursor, limit)
    items = [
        FeedItem(
            id=row["id"],
            author_id=row["author_id"],
            body=row["body"],
            created_at=row["created_at"],
            author=FeedAuthor(
                id=row["author_id"],
                handle=row["author_handle"],
                display_name=row["author_display_name"],
            ),
        )
        for row in rows
    ]
    # A full page means there may be more; a short page is the end of the feed.
    next_cursor = rows[-1]["id"] if len(rows) == limit else None
    return items, next_cursor


@router.get("", response_model=FeedPage, dependencies=[Depends(rate_limit)])
async def get_feed(
    response: Response,
    viewer_id: str | None = Query(
        default=None, description="Viewer whose timeline is read"
    ),
    limit: int = Query(default=20, ge=1, le=100),
    cursor: str | None = Query(default=None, description="Last post id of the previous page"),
    pool: asyncpg.Pool = Depends(get_db),
    kv: redis.Redis = Depends(get_redis),
    user_id: str | None = Depends(optional_user_id),
) -> FeedPage:
    """Return the viewer's feed from Redis, or from Postgres when Redis is down.

    ``viewer_id`` stays the explicit Phase 02 way to pick the viewer. A Bearer
    token is an alternative: when it is present and ``viewer_id`` is not, the
    token's user id is the viewer.
    """
    viewer_id = viewer_id or user_id
    if viewer_id is None:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="viewer_id or a Bearer token is required",
        )

    if redis_breaker.allow():
        try:
            items, next_cursor = await _redis_page(pool, kv, viewer_id, limit, cursor)
        except Exception as exc:
            if not is_transport_error(exc):
                raise
            tripped = redis_breaker.record_failure()
            logger.warning(
                "feed redis read failed; serving postgres fallback",
                extra={
                    "error": type(exc).__name__,
                    "breaker": redis_breaker.state.value,
                    "tripped": tripped,
                },
            )
        else:
            redis_breaker.record_success()
            response.headers["X-Feed-Source"] = "redis"
            return FeedPage(items=items, next_cursor=next_cursor)
    else:
        logger.debug(
            "feed circuit breaker open; serving postgres fallback",
            extra={"breaker": redis_breaker.state.value},
        )

    items, next_cursor = await _postgres_page(pool, viewer_id, limit, cursor)
    response.headers["X-Feed-Source"] = "postgres-fallback"
    return FeedPage(items=items, next_cursor=next_cursor)
