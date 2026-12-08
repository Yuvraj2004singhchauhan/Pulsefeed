"""Post endpoints: create, and soft-delete."""

from __future__ import annotations

import asyncpg
from fastapi import APIRouter, Depends, HTTPException, Response, status

from app.api_server.deps import get_db
from app.api_server.schemas import CreatePostRequest, PostOut
from app.shared.ulid_gen import new_ulid

router = APIRouter(prefix="/posts", tags=["posts"])

POST_COLUMNS = "id, author_id, body, deleted_at, created_at"


@router.post("", response_model=PostOut, status_code=status.HTTP_201_CREATED)
async def create_post(
    payload: CreatePostRequest, pool: asyncpg.Pool = Depends(get_db)
) -> PostOut:
    """Insert a post with a ULID id; the FK violation means the author is unknown."""
    try:
        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                f"""
                INSERT INTO posts (id, author_id, body)
                VALUES ($1, $2, $3)
                RETURNING {POST_COLUMNS}
                """,
                new_ulid(),
                payload.author_id,
                payload.body,
            )
    except asyncpg.ForeignKeyViolationError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"unknown author id: {payload.author_id}",
        ) from exc
    return PostOut(**dict(row))


@router.delete("/{post_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_post(post_id: str, pool: asyncpg.Pool = Depends(get_db)) -> Response:
    """Soft-delete a post; a repeat delete stays a no-op rather than an error."""
    async with pool.acquire() as conn:
        deleted = await conn.fetchval(
            """
            UPDATE posts
               SET deleted_at = NOW()
             WHERE id = $1 AND deleted_at IS NULL
            RETURNING id
            """,
            post_id,
        )
        if deleted is None:
            exists = await conn.fetchval("SELECT 1 FROM posts WHERE id = $1", post_id)
            if exists is None:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND, detail=f"unknown post id: {post_id}"
                )
    return Response(status_code=status.HTTP_204_NO_CONTENT)
