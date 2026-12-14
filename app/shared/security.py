"""Password hashing and signed access tokens (Phase 06).

Argon2 is deliberately CPU- and memory-hard, so every hash and verify call here
is synchronous and is always invoked from a route with
``await asyncio.to_thread(...)``. The worker thread does the expensive work and
the asyncio event loop keeps serving other requests.

JWT access tokens are signed with ``jwt_secret`` / ``jwt_algorithm`` from the
settings and carry the user id in ``sub``.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from functools import lru_cache

import jwt
from argon2 import PasswordHasher
from argon2.exceptions import InvalidHashError, VerificationError

from app.shared.config import get_settings

_hasher = PasswordHasher()

# Verified against when a login handle is unknown, so an unknown handle costs
# the same Argon2 work as a known handle with a wrong password. Login timing
# therefore cannot be used to enumerate real accounts.
_DUMMY_PASSWORD = "pulsefeed-dummy-password-never-matches"


@lru_cache(maxsize=1)
def dummy_hash() -> str:
    """A real Argon2 hash of a password nobody can log in with."""
    return _hasher.hash(_DUMMY_PASSWORD)


def hash_password(password: str) -> str:
    """Return an Argon2id hash. Call through ``asyncio.to_thread``."""
    return _hasher.hash(password)


def verify_password(password_hash: str, password: str) -> bool:
    """Return True on a match, False for a mismatch or an unusable hash."""
    try:
        return _hasher.verify(password_hash, password)
    except (VerificationError, InvalidHashError):
        return False


def create_access_token(user_id: str, handle: str) -> str:
    """Sign a JWT whose ``sub`` claim is the user id."""
    settings = get_settings()
    issued = datetime.now(timezone.utc)
    claims = {
        "sub": user_id,
        "handle": handle,
        "iat": issued,
        "exp": issued + timedelta(seconds=settings.jwt_ttl_seconds),
    }
    return jwt.encode(claims, settings.jwt_secret, algorithm=settings.jwt_algorithm)


def token_subject(token: str) -> str | None:
    """Return the ``sub`` claim of a valid token, or None for any bad token."""
    settings = get_settings()
    try:
        claims = jwt.decode(
            token, settings.jwt_secret, algorithms=[settings.jwt_algorithm]
        )
    except jwt.InvalidTokenError:
        return None
    subject = claims.get("sub")
    return subject if isinstance(subject, str) and subject else None
