"""FastAPI application: startup wiring for the shared asyncpg pool."""

from __future__ import annotations

from contextlib import asynccontextmanager
from time import perf_counter
from typing import AsyncIterator

from fastapi import FastAPI, Request
from fastapi.responses import Response

from app.api_server.auth import router as auth_router
from app.api_server.feed import router as feed_router
from app.api_server.health import router as health_router
from app.api_server.posts import router as posts_router
from app.api_server.users import router as users_router
from app.shared.db import QueryCounter, close_pool, current_query_counter, init_pool
from app.shared.kv import close_kv, init_kv
from app.shared.logger import configure_logging


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    configure_logging()
    await init_pool()
    init_kv()
    try:
        yield
    finally:
        await close_kv()
        await close_pool()


async def _timing_middleware(request: Request, call_next) -> Response:
    """Tag every response with wall-clock time and the number of SQL statements run."""
    counter = QueryCounter()
    token = current_query_counter.set(counter)
    started = perf_counter()
    try:
        response = await call_next(request)
    finally:
        current_query_counter.reset(token)
    response.headers["X-Response-Time-Ms"] = f"{(perf_counter() - started) * 1000:.3f}"
    response.headers["X-DB-Queries"] = str(counter.count)
    return response


def create_app() -> FastAPI:
    app = FastAPI(title="PulseFeed API", version="0.7.0", lifespan=lifespan)
    app.middleware("http")(_timing_middleware)
    app.include_router(health_router)
    app.include_router(auth_router)
    app.include_router(users_router)
    app.include_router(posts_router)
    app.include_router(feed_router)
    return app


app = create_app()
