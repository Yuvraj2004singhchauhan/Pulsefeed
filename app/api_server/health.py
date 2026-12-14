"""Phase 07: liveness and readiness probes.

``GET /healthz`` is process liveness only: it answers 200 while the event loop
is running and never opens a database or Redis connection. A container restart
policy should use it.

``GET /readyz`` checks the two stores the API needs: ``SELECT 1`` on Postgres and
``PING`` on Redis. Any unreachable dependency answers ``503`` with a body that
names which check failed, so a load balancer stops sending traffic.
"""

from __future__ import annotations

import asyncio
from typing import Awaitable, Callable

from fastapi import APIRouter
from fastapi.responses import JSONResponse

from app.shared.config import get_settings
from app.shared.db import ping as ping_postgres
from app.shared.kv import ping as ping_redis

router = APIRouter(tags=["health"])


async def _probe(check: Callable[[], Awaitable[bool]]) -> str:
    """Run one readiness check with a timeout; return ``ok`` or the reason."""
    try:
        async with asyncio.timeout(get_settings().readiness_timeout_seconds):
            healthy = await check()
    except Exception as exc:  # noqa: BLE001 - a probe reports, never raises
        # The exception type is enough for operators; the message may echo the
        # connection URL.
        return f"unavailable ({type(exc).__name__})"
    return "ok" if healthy else "unavailable"


@router.get("/healthz")
async def healthz() -> dict[str, str]:
    """Liveness: the process can serve requests. Touches no external service."""
    return {"status": "ok"}


@router.get("/readyz", response_model=None)
async def readyz() -> dict[str, object] | JSONResponse:
    """Readiness: Postgres and Redis both answer right now."""
    postgres, redis = await asyncio.gather(
        _probe(ping_postgres),
        _probe(ping_redis),
    )
    checks = {"postgres": postgres, "redis": redis}
    # Postgres is the source of truth, so its failure is a hard "not ready".
    ready = postgres == "ok" and redis == "ok"
    payload: dict[str, object] = {
        "status": "ready" if ready else "not ready",
        "checks": checks,
    }
    if not ready:
        return JSONResponse(status_code=503, content=payload)
    return payload
