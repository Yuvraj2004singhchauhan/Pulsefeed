"""Naive pull feed (Phase 02): a direct Postgres JOIN over posts and follows.

The feed is keyset-paginated on the ULID primary key: ``posts.id < $cursor``
walks the index backwards, so page N costs the same as page 1 and no ``OFFSET``
scan is ever performed.
"""

from __future__ import annotations

import asyncpg
from fastapi import APIRouter, Depends, Query

from app.api_server.deps import get_db
from app.api_server.schemas import FeedAuthor, FeedItem, FeedPage

router = APIRouter(prefix="/feed", tags=["feed"])

# The covering index on follows (follower_id, followee_id) drives the join;
# posts.id is the ULID primary key, so the backward index scan is both the
# filter (id < cursor) and the sort order (id DESC).
FEED_SQL = """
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


@router.get("", response_model=FeedPage)
async def get_feed(
    viewer_id: str = Query(description="Viewer whose follow graph is read"),
    limit: int = Query(default=20, ge=1, le=100),
    cursor: str | None = Query(default=None, description="Last post id of the previous page"),
    pool: asyncpg.Pool = Depends(get_db),
) -> FeedPage:
    """Return the viewer's feed, newest first, as one keyset-paginated query."""
    rows = await pool.fetch(FEED_SQL, viewer_id, cursor, limit)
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
    return FeedPage(items=items, next_cursor=next_cursor)
