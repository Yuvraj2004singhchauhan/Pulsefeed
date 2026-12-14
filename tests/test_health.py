"""Phase 07: /healthz liveness and /readyz readiness probes."""

from __future__ import annotations

import httpx
import pytest
from conftest import FlakyRedis

from app.api_server import health as health_module


async def test_healthz_is_liveness_only(client: httpx.AsyncClient) -> None:
    response = await client.get("/healthz")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}
    # No SQL ran, so the process is alive even before its stores answer.
    assert response.headers["X-DB-Queries"] == "0"


async def test_healthz_ignores_unreachable_dependencies(
    client: httpx.AsyncClient,
    flaky_redis: FlakyRedis,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    flaky_redis.down = True

    async def broken_postgres() -> bool:
        raise ConnectionError("postgres is down")

    monkeypatch.setattr(health_module, "ping_postgres", broken_postgres)

    health = await client.get("/healthz")
    ready = await client.get("/readyz")

    assert health.status_code == 200
    assert health.json() == {"status": "ok"}
    assert ready.status_code == 503


async def test_readyz_reports_both_stores_healthy(client: httpx.AsyncClient) -> None:
    response = await client.get("/readyz")

    assert response.status_code == 200
    assert response.json() == {
        "status": "ready",
        "checks": {"postgres": "ok", "redis": "ok"},
    }


async def test_readyz_returns_503_when_redis_is_down(
    client: httpx.AsyncClient, flaky_redis: FlakyRedis
) -> None:
    flaky_redis.down = True

    response = await client.get("/readyz")

    assert response.status_code == 503
    body = response.json()
    assert body["status"] == "not ready"
    assert body["checks"]["postgres"] == "ok"
    assert body["checks"]["redis"] == "unavailable (ConnectionError)"

    flaky_redis.down = False
    assert (await client.get("/readyz")).status_code == 200


async def test_readyz_returns_503_when_postgres_is_down(
    client: httpx.AsyncClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def broken_postgres() -> bool:
        raise ConnectionError("postgres is down")

    monkeypatch.setattr(health_module, "ping_postgres", broken_postgres)

    response = await client.get("/readyz")

    assert response.status_code == 503
    body = response.json()
    assert body["checks"]["postgres"] == "unavailable (ConnectionError)"
    assert body["checks"]["redis"] == "ok"
