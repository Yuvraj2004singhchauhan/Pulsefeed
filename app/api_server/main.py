"""FastAPI application: startup wiring for the shared asyncpg pool."""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import AsyncIterator

from fastapi import FastAPI

from app.api_server.posts import router as posts_router
from app.api_server.users import router as users_router
from app.shared.db import close_pool, init_pool
from app.shared.logger import configure_logging


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    configure_logging()
    await init_pool()
    try:
        yield
    finally:
        await close_pool()


def create_app() -> FastAPI:
    app = FastAPI(title="PulseFeed API", version="0.1.0", lifespan=lifespan)
    app.include_router(users_router)
    app.include_router(posts_router)
    return app


app = create_app()
