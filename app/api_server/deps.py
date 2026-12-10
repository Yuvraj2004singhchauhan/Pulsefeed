"""Shared FastAPI dependencies."""

from __future__ import annotations

import asyncpg
import redis.asyncio as redis
from fastapi import Depends

from app.shared.db import get_pool
from app.shared.kv import get_kv


async def get_db() -> asyncpg.Pool:
    """Yield the process-wide asyncpg pool created during app startup."""
    return get_pool()


async def get_redis() -> redis.Redis:
    """Yield the process-wide Redis client created during app startup."""
    return get_kv()


DbPool = Depends(get_db)
RedisClient = Depends(get_redis)
