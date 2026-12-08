"""User and follow-graph endpoints."""

from __future__ import annotations

import asyncpg
from fastapi import APIRouter, Depends, HTTPException, status

from app.api_server.deps import get_db
from app.api_server.schemas import (
    CreateUserRequest,
    FollowRequest,
    FollowState,
    UserOut,
)
from app.shared.ulid_gen import new_ulid

router = APIRouter(prefix="/users", tags=["users"])

# One statement keeps the edge insert and the counter increment atomic: the
# increment is driven by the row the INSERT actually produced, so replaying a
# duplicate follow adds zero. The UPDATE also takes a row lock on the followee,
# which serialises concurrent followers onto the correct final count.
FOLLOW_SQL = """
WITH ins AS (
    INSERT INTO follows (follower_id, followee_id)
    VALUES ($1, $2)
    ON CONFLICT (follower_id, followee_id) DO NOTHING
    RETURNING 1
), upd AS (
    UPDATE users
       SET follower_count = COALESCE(follower_count, 0) + (SELECT COUNT(*) FROM ins)
     WHERE id = $2
    RETURNING follower_count
)
SELECT (SELECT COUNT(*) FROM ins)::int AS inserted,
       (SELECT follower_count FROM upd)    AS follower_count
"""

# The mirror image: a counter only drops by the rows the DELETE actually
# removed, and GREATEST stops a double-unfollow from going negative.
UNFOLLOW_SQL = """
WITH del AS (
    DELETE FROM follows
     WHERE follower_id = $1 AND followee_id = $2
    RETURNING 1
), upd AS (
    UPDATE users
       SET follower_count = GREATEST(COALESCE(follower_count, 0) - (SELECT COUNT(*) FROM del), 0)
     WHERE id = $2
    RETURNING follower_count
)
SELECT (SELECT COUNT(*) FROM del)::int AS removed,
       (SELECT follower_count FROM upd)  AS follower_count
"""


@router.post("", response_model=UserOut, status_code=status.HTTP_201_CREATED)
async def create_user(payload: CreateUserRequest, pool: asyncpg.Pool = Depends(get_db)) -> UserOut:
    """Create a user with a time-sortable ULID id."""
    try:
        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                INSERT INTO users (id, handle, display_name, password_hash)
                VALUES ($1, $2, $3, $4)
                RETURNING id, handle, display_name, follower_count, created_at
                """,
                new_ulid(),
                payload.handle,
                payload.display_name,
                payload.password_hash,
            )
    except asyncpg.UniqueViolationError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"handle {payload.handle!r} already exists",
        ) from exc
    return UserOut(**dict(row))


async def _require_users(conn: asyncpg.Connection, *ids: str) -> None:
    found = {
        row["id"]
        for row in await conn.fetch("SELECT id FROM users WHERE id = ANY($1::text[])", list(ids))
    }
    missing = [user_id for user_id in ids if user_id not in found]
    if missing:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"unknown user id(s): {', '.join(missing)}",
        )


@router.post("/{user_id}/follow", response_model=FollowState)
async def follow_user(
    user_id: str,
    payload: FollowRequest,
    pool: asyncpg.Pool = Depends(get_db),
) -> FollowState:
    """Follow ``user_id``; replaying the request is a no-op that keeps the count exact."""
    if user_id == payload.follower_id:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST, detail="users cannot follow themselves"
        )

    async with pool.acquire() as conn:
        async with conn.transaction():
            await _require_users(conn, payload.follower_id, user_id)
            row = await conn.fetchrow(FOLLOW_SQL, payload.follower_id, user_id)

    return FollowState(
        follower_id=payload.follower_id,
        followee_id=user_id,
        following=row["inserted"] > 0,
        follower_count=row["follower_count"],
    )


@router.delete("/{user_id}/follow", response_model=FollowState)
async def unfollow_user(
    user_id: str,
    payload: FollowRequest,
    pool: asyncpg.Pool = Depends(get_db),
) -> FollowState:
    """Unfollow ``user_id``; replaying the request is a no-op."""
    async with pool.acquire() as conn:
        async with conn.transaction():
            await _require_users(conn, payload.follower_id, user_id)
            row = await conn.fetchrow(UNFOLLOW_SQL, payload.follower_id, user_id)

    return FollowState(
        follower_id=payload.follower_id,
        followee_id=user_id,
        following=False,
        follower_count=row["follower_count"],
    )
