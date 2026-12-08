"""Shared FastAPI dependencies."""

from __future__ import annotations

import asyncpg
from fastapi import Depends

from app.shared.db import get_pool


async def get_db() -> asyncpg.Pool:
    """Yield the process-wide asyncpg pool created during app startup."""
    return get_pool()


DbPool = Depends(get_db)
