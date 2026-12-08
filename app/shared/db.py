"""asyncpg connection pool, shared by the API server and the fanout worker."""

from __future__ import annotations

import asyncpg

from app.shared.config import get_settings

_pool: asyncpg.Pool | None = None


async def init_pool(database_url: str | None = None) -> asyncpg.Pool:
    """Create the process-wide pool. Safe to call once at startup."""
    global _pool
    if _pool is not None:
        return _pool
    settings = get_settings()
    _pool = await asyncpg.create_pool(
        dsn=database_url or settings.database_url,
        min_size=settings.db_pool_min_size,
        max_size=settings.db_pool_max_size,
        command_timeout=settings.db_command_timeout,
    )
    return _pool


def get_pool() -> asyncpg.Pool:
    if _pool is None:
        raise RuntimeError("db pool not initialized; call init_pool() first")
    return _pool


async def close_pool() -> None:
    global _pool
    if _pool is not None:
        await _pool.close()
        _pool = None


async def ping() -> bool:
    """Return True when the database answers a trivial query."""
    async with get_pool().acquire() as conn:
        return await conn.fetchval("SELECT 1") == 1
