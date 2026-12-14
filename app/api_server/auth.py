"""Phase 06: registration, login, and Bearer-token authentication.

``POST /auth/register`` creates a user with an Argon2id password hash and
returns a signed JWT. ``POST /auth/login`` verifies the password and returns the
same token shape. Both hash and verify off the event loop with
``asyncio.to_thread``.

``optional_user_id`` is the backward-compatible door: a request may carry
``Authorization: Bearer <token>``, may pass ``viewer_id`` / ``author_id``
exactly as before, or both. Existing clients and k6 scripts are unaffected.
"""

from __future__ import annotations

import asyncio

import asyncpg
from fastapi import APIRouter, Depends, HTTPException, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from app.api_server.deps import get_db
from app.api_server.schemas import (
    LoginRequest,
    RegisterRequest,
    TokenOut,
    UserOut,
)
from app.shared.config import get_settings
from app.shared.security import (
    create_access_token,
    dummy_hash,
    hash_password,
    token_subject,
    verify_password,
)
from app.shared.ulid_gen import new_ulid

router = APIRouter(prefix="/auth", tags=["auth"])

USER_COLUMNS = "id, handle, display_name, follower_count, created_at"

_bearer = HTTPBearer(auto_error=False)

_UNAUTHORIZED = HTTPException(
    status_code=status.HTTP_401_UNAUTHORIZED,
    detail="invalid or missing access token",
    headers={"WWW-Authenticate": "Bearer"},
)


def _token_response(row: asyncpg.Record) -> TokenOut:
    settings = get_settings()
    return TokenOut(
        access_token=create_access_token(row["id"], row["handle"]),
        token_type="bearer",
        expires_in=settings.jwt_ttl_seconds,
        user=UserOut(
            id=row["id"],
            handle=row["handle"],
            display_name=row["display_name"],
            follower_count=row["follower_count"],
            created_at=row["created_at"],
        ),
    )


@router.post("/register", response_model=TokenOut, status_code=status.HTTP_201_CREATED)
async def register(
    payload: RegisterRequest, pool: asyncpg.Pool = Depends(get_db)
) -> TokenOut:
    """Create an account and return an access token."""
    handle = payload.handle.strip()
    # Hashing happens for a duplicate handle too, so registration timing does
    # not reveal which handles already exist either.
    password_hash = await asyncio.to_thread(hash_password, payload.password)
    try:
        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                f"""
                INSERT INTO users (id, handle, display_name, password_hash)
                VALUES ($1, $2, $3, $4)
                RETURNING {USER_COLUMNS}
                """,
                new_ulid(),
                handle,
                payload.display_name.strip(),
                password_hash,
            )
    except asyncpg.UniqueViolationError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"handle {handle!r} already exists",
        ) from exc
    return _token_response(row)


@router.post("/login", response_model=TokenOut)
async def login(
    payload: LoginRequest, pool: asyncpg.Pool = Depends(get_db)
) -> TokenOut:
    """Verify a password and return an access token.

    An unknown handle still runs one Argon2 verification against a dummy hash,
    so the response time is the same as a wrong password on a real account.
    """
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            f"SELECT {USER_COLUMNS}, password_hash FROM users WHERE handle = $1",
            payload.handle.strip(),
        )

    stored_hash = row["password_hash"] if row is not None else None
    valid = await asyncio.to_thread(
        verify_password, stored_hash or dummy_hash(), payload.password
    )
    if row is None or not stored_hash or not valid:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="invalid handle or password",
            headers={"WWW-Authenticate": "Bearer"},
        )
    return _token_response(row)


async def optional_user_id(
    credentials: HTTPAuthorizationCredentials | None = Depends(_bearer),
) -> str | None:
    """User id from the Bearer token, or None when no token was sent."""
    if credentials is None:
        return None
    subject = token_subject(credentials.credentials)
    if subject is None:
        raise _UNAUTHORIZED
    return subject


async def current_user_id(
    credentials: HTTPAuthorizationCredentials | None = Depends(_bearer),
) -> str:
    """User id from a Bearer token; 401 when the token is missing or invalid."""
    if credentials is None:
        raise _UNAUTHORIZED
    subject = token_subject(credentials.credentials)
    if subject is None:
        raise _UNAUTHORIZED
    return subject
