"""Redis connection pool client for cache, timelines, and the fanout stream."""

from __future__ import annotations

import redis.asyncio as redis

from app.shared.config import get_settings

_client: redis.Redis | None = None


def init_kv(redis_url: str | None = None) -> redis.Redis:
    """Create the process-wide Redis client. Safe to call once at startup."""
    global _client
    if _client is not None:
        return _client
    settings = get_settings()
    _client = redis.from_url(
        redis_url or settings.redis_url,
        max_connections=settings.redis_max_connections,
        socket_timeout=settings.redis_socket_timeout,
        socket_connect_timeout=settings.redis_socket_connect_timeout,
        decode_responses=True,
    )
    return _client


def get_kv() -> redis.Redis:
    if _client is None:
        raise RuntimeError("redis client not initialized; call init_kv() first")
    return _client


async def close_kv() -> None:
    global _client
    if _client is not None:
        await _client.aclose()
        _client = None


async def ping() -> bool:
    """Return True when Redis answers PING."""
    return bool(await get_kv().ping())
