"""Integration-test fixtures.

Tests run against a separate ``pulsefeed_test`` database (derived from
``DATABASE_URL``, or ``TEST_DATABASE_URL`` when set) so the seeded development
data is never truncated. The schema is created from ``migrations/*.sql`` once per
session and every test starts from empty tables.
"""

from __future__ import annotations

import asyncio
import os
from collections.abc import Iterator
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import asyncpg
import httpx
import pytest
import pytest_asyncio
import redis.asyncio as redis

from app.api_server.main import create_app
from app.shared import kv as kv_module
from app.shared.config import get_settings
from app.shared.db import close_pool, init_pool
from app.shared.kv import close_kv, get_kv, init_kv

PROJECT_ROOT = Path(__file__).resolve().parents[1]
MIGRATIONS = sorted((PROJECT_ROOT / "migrations").glob("*.sql"))
TEST_DB_NAME = "pulsefeed_test"
# Timelines and streams live in their own Redis database, never in dev db 0.
TEST_REDIS_DB = 15


def _with_database(url: str, name: str) -> str:
    parts = urlsplit(url)
    return urlunsplit(parts._replace(path=f"/{name}"))


def test_database_url() -> str:
    explicit = os.environ.get("TEST_DATABASE_URL")
    if explicit:
        return explicit
    return _with_database(get_settings().database_url, TEST_DB_NAME)


def test_redis_url() -> str:
    explicit = os.environ.get("TEST_REDIS_URL")
    if explicit:
        return explicit
    parts = urlsplit(get_settings().redis_url)
    return urlunsplit(parts._replace(path=f"/{TEST_REDIS_DB}"))


async def _prepare_database() -> None:
    base_url = _with_database(test_database_url(), "postgres")
    admin = await asyncpg.connect(base_url)
    try:
        exists = await admin.fetchval("SELECT 1 FROM pg_database WHERE datname = $1", TEST_DB_NAME)
        if not exists:
            await admin.execute(f'CREATE DATABASE "{TEST_DB_NAME}"')
    finally:
        await admin.close()

    conn = await asyncpg.connect(test_database_url())
    try:
        for path in MIGRATIONS:
            await conn.execute(path.read_text(encoding="utf-8"))
    finally:
        await conn.close()


@pytest.fixture(scope="session", autouse=True)
def prepared_database() -> str:
    """Create the test database and schema before any test runs."""
    url = test_database_url()
    asyncio.run(_prepare_database())
    return url


@pytest_asyncio.fixture
async def db() -> asyncpg.Connection:
    """A clean database: truncate every domain table, then hand over a connection."""
    conn = await asyncpg.connect(test_database_url())
    await conn.execute("TRUNCATE TABLE posts, follows, users")
    try:
        yield conn
    finally:
        await conn.close()


@pytest_asyncio.fixture
async def client(db: asyncpg.Connection) -> httpx.AsyncClient:
    """API client bound to the test database and Redis db (no app lifespan)."""
    await init_pool(test_database_url())
    kv = init_kv(test_redis_url())
    await kv.flushdb()
    app = create_app()
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://pulsefeed.test") as http:
        yield http
    await close_kv()
    await close_pool()


@pytest_asyncio.fixture
async def kv(client: httpx.AsyncClient) -> redis.Redis:
    """The flushed test Redis client (created by the ``client`` fixture)."""
    return get_kv()


class FlakyRedis:
    """Delegating Redis stand-in that can simulate an outage.

    Swap it into ``app.shared.kv._client`` with the ``flaky_redis`` fixture;
    ``down`` makes every command raise ``redis.ConnectionError`` the way a
    stopped container does.
    """

    def __init__(self, inner: redis.Redis) -> None:
        self.inner = inner
        self.down = False
        # All commands, and the subset the feed read path uses (timelines and
        # the payload cache), so a test can prove the breaker skipped Redis.
        self.calls = 0
        self.feed_reads = 0

    def _guard(self, *, feed_read: bool = False) -> None:
        self.calls += 1
        if feed_read:
            self.feed_reads += 1
        if self.down:
            raise redis.ConnectionError("simulated redis outage")

    async def zrevrange(self, *args, **kwargs):
        self._guard(feed_read=True)
        return await self.inner.zrevrange(*args, **kwargs)

    async def zrevrangebyscore(self, *args, **kwargs):
        self._guard(feed_read=True)
        return await self.inner.zrevrangebyscore(*args, **kwargs)

    async def mget(self, *args, **kwargs):
        self._guard(feed_read=True)
        return await self.inner.mget(*args, **kwargs)

    async def xadd(self, *args, **kwargs):
        self._guard()
        return await self.inner.xadd(*args, **kwargs)

    async def delete(self, *args, **kwargs):
        self._guard()
        return await self.inner.delete(*args, **kwargs)

    async def ping(self, *args, **kwargs):
        self._guard()
        return await self.inner.ping(*args, **kwargs)

    def pipeline(self, *args, **kwargs):
        self._guard(feed_read=True)
        return self.inner.pipeline(*args, **kwargs)

    def register_script(self, script: str):
        self._guard()
        inner = self.inner.register_script(script)

        async def call(*args, **kwargs):
            self._guard()
            return await inner(*args, **kwargs)

        return call

    async def aclose(self) -> None:
        await self.inner.aclose()


@pytest.fixture(autouse=True)
def isolated_circuit_breaker() -> Iterator[None]:
    """Every test starts and ends with a closed feed breaker."""
    from app.api_server.feed import redis_breaker

    redis_breaker.reset()
    yield
    redis_breaker.reset()


@pytest_asyncio.fixture
async def flaky_redis(kv: redis.Redis, monkeypatch: pytest.MonkeyPatch) -> FlakyRedis:
    """A Redis client for the feed that can be switched off mid-test."""
    proxy = FlakyRedis(kv)
    monkeypatch.setattr(kv_module, "_client", proxy)
    return proxy


async def create_user(
    client: httpx.AsyncClient, handle: str, display_name: str | None = None
) -> dict:
    response = await client.post(
        "/users", json={"handle": handle, "display_name": display_name or handle.title()}
    )
    assert response.status_code == 201, response.text
    return response.json()
