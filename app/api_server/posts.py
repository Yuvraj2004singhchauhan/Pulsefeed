"""Post endpoints: create, and soft-delete."""

from __future__ import annotations

import asyncpg
import redis.asyncio as redis
from fastapi import APIRouter, Depends, HTTPException, Response, status

from app.api_server.auth import optional_user_id
from app.api_server.cache import post_key, user_key
from app.api_server.deps import get_db, get_redis
from app.api_server.schemas import CreatePostRequest, PostOut
from app.shared.config import get_settings
from app.shared.ratelimit import rate_limit
from app.shared.ulid_gen import new_ulid

router = APIRouter(prefix="/posts", tags=["posts"])

POST_COLUMNS = "id, author_id, body, deleted_at, created_at"


@router.post(
    "",
    response_model=PostOut,
    status_code=status.HTTP_201_CREATED,
    dependencies=[Depends(rate_limit)],
)
async def create_post(
    payload: CreatePostRequest,
    pool: asyncpg.Pool = Depends(get_db),
    kv: redis.Redis = Depends(get_redis),
    user_id: str | None = Depends(optional_user_id),
) -> PostOut:
    """Insert a post with a ULID id and publish it for the fanout worker.

    The author is taken from ``author_id`` (Phase 01 behaviour) or, when that is
    omitted, from the Bearer token's user id.
    """
    author_id = payload.author_id or user_id
    if author_id is None:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="author_id or a Bearer token is required",
        )
    try:
        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                f"""
                INSERT INTO posts (id, author_id, body)
                VALUES ($1, $2, $3)
                RETURNING {POST_COLUMNS}
                """,
                new_ulid(),
                author_id,
                payload.body,
            )
    except asyncpg.ForeignKeyViolationError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"unknown author id: {author_id}",
        ) from exc

    # Committed before the event is published: the worker can only fan out a
    # post that already exists, and the stream is durable once XADD returns.
    await kv.xadd(
        get_settings().post_stream,
        {"post_id": row["id"], "author_id": row["author_id"]},
    )
    return PostOut(**dict(row))


@router.delete("/{post_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_post(
    post_id: str,
    pool: asyncpg.Pool = Depends(get_db),
    kv: redis.Redis = Depends(get_redis),
) -> Response:
    """Soft-delete a post; a repeat delete stays a no-op rather than an error.

    Timeline entries are left untouched: hydration filters ``deleted_at`` so a
    deleted post disappears from every feed without a fanout sweep. The cached
    post payload (and the author card hydrated beside it) is dropped so a warm
    cache cannot keep serving the body.
    """
    async with pool.acquire() as conn:
        deleted = await conn.fetchrow(
            """
            UPDATE posts
               SET deleted_at = NOW()
             WHERE id = $1 AND deleted_at IS NULL
            RETURNING id, author_id
            """,
            post_id,
        )
        if deleted is None:
            exists = await conn.fetchval("SELECT 1 FROM posts WHERE id = $1", post_id)
            if exists is None:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND, detail=f"unknown post id: {post_id}"
                )
        else:
            await kv.delete(post_key(post_id), user_key(deleted["author_id"]))
    return Response(status_code=status.HTTP_204_NO_CONTENT)
