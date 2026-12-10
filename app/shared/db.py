"""asyncpg connection pool, shared by the API server and the fanout worker."""

from __future__ import annotations

from contextvars import ContextVar

import asyncpg

from app.shared.config import get_settings

_pool: asyncpg.Pool | None = None


class QueryCounter:
    """Mutable per-request tally of executed SQL statements.

    asyncpg invokes query loggers through ``loop.call_soon``, which runs in a
    copy of the scheduling context. A plain ``int`` contextvar would therefore
    never be seen by the request task, but a shared mutable object is.
    """

    __slots__ = ("count",)

    def __init__(self) -> None:
        self.count = 0


current_query_counter: ContextVar[QueryCounter | None] = ContextVar(
    "current_query_counter", default=None
)


# asyncpg issues a reset script itself while recycling a pooled connection; it is
# not application work, so it must not appear in X-DB-Queries.
_HOUSEKEEPING_PREFIX = "SELECT pg_advisory_unlock_all();"


def _log_query(record: asyncpg.LoggedQuery) -> None:
    counter = current_query_counter.get()
    if counter is None or record.exception is not None:
        return
    if record.query.lstrip().startswith(_HOUSEKEEPING_PREFIX):
        return
    counter.count += 1


async def _init_connection(conn: asyncpg.Connection) -> None:
    conn.add_query_logger(_log_query)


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
        init=_init_connection,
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
