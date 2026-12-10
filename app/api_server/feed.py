"""Redis-backed timeline feed (Phase 03).

``GET /feed`` no longer joins the follow graph. The fanout worker has already
pushed every new post id into ``timeline:<viewer_id>``; here we read the newest
``limit + 1`` ids from that sorted set and hydrate them with a single Postgres
query (``WHERE id = ANY($1)``). Page boundaries are keyset positions in the
sorted set (score = ULID millisecond timestamp, member = post id), so no page
ever shifts under concurrent writes.
"""

from __future__ import annotations

import asyncpg
import redis.asyncio as redis
from fastapi import APIRouter, Depends, Query, Response

from app.api_server.deps import get_db, get_redis
from app.api_server.schemas import FeedAuthor, FeedItem, FeedPage
from app.fanout_worker.worker import timeline_key
from app.shared.ulid_gen import ulid_timestamp_ms

router = APIRouter(prefix="/feed", tags=["feed"])

# One statement for the whole page, no matter how many authors are on it.
HYDRATE_SQL = """
SELECT p.id, p.author_id, p.body, p.created_at,
       u.handle       AS author_handle,
       u.display_name AS author_display_name
  FROM posts p
  JOIN users u ON u.id = p.author_id
 WHERE p.id = ANY($1::text[])
   AND p.deleted_at IS NULL
"""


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


@router.get("", response_model=FeedPage)
async def get_feed(
    response: Response,
    viewer_id: str = Query(description="Viewer whose timeline is read"),
    limit: int = Query(default=20, ge=1, le=100),
    cursor: str | None = Query(default=None, description="Last post id of the previous page"),
    pool: asyncpg.Pool = Depends(get_db),
    kv: redis.Redis = Depends(get_redis),
) -> FeedPage:
    """Return the viewer's pre-computed timeline, newest first."""
    post_ids = await _timeline_ids(kv, viewer_id, limit, cursor)

    rows = await pool.fetch(HYDRATE_SQL, post_ids[:limit]) if post_ids else []
    by_id = {row["id"]: row for row in rows}

    items: list[FeedItem] = []
    for post_id in post_ids[:limit]:
        row = by_id.get(post_id)
        if row is None:  # soft-deleted since it was fanned out
            continue
        items.append(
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
        )

    # A full page with a spare id behind it means there is a next page.
    next_cursor = post_ids[limit - 1] if len(post_ids) > limit else None
    response.headers["X-Feed-Source"] = "redis"
    return FeedPage(items=items, next_cursor=next_cursor)
