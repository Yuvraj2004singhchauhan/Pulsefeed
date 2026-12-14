"""Phase 07: circuit breaker unit tests and Redis fallback integration tests."""

from __future__ import annotations

import asyncpg
import httpx
import pytest
import redis.asyncio as redis
from conftest import FlakyRedis, create_user

from app.api_server import feed as feed_module
from app.fanout_worker.worker import drain_once
from app.shared.circuit_breaker import BreakerState, CircuitBreaker
from app.shared.config import get_settings


class FakeClock:
    """Controllable monotonic clock, so the 10 s window and 15 s cooldown are instant."""

    def __init__(self, start: float = 1_000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


# -- breaker state machine, no I/O -------------------------------------------


def test_breaker_opens_after_three_failures_and_closes_after_a_probe() -> None:
    clock = FakeClock()
    breaker = CircuitBreaker(clock=clock)

    assert breaker.state is BreakerState.CLOSED
    assert breaker.allow()

    assert breaker.record_failure() is False
    assert breaker.record_failure() is False
    assert breaker.state is BreakerState.CLOSED

    assert breaker.record_failure() is True
    assert breaker.state is BreakerState.OPEN
    assert breaker.allow() is False
    assert breaker.trips == 1

    # Still inside the 15 s cooldown: fail fast, no probe.
    clock.advance(14.9)
    assert breaker.state is BreakerState.OPEN
    assert breaker.allow() is False

    # Cooldown over: HALF_OPEN allows exactly one probe.
    clock.advance(0.2)
    assert breaker.state is BreakerState.HALF_OPEN
    assert breaker.allow() is True
    assert breaker.allow() is False
    assert breaker.probes == 1

    breaker.record_success()
    assert breaker.state is BreakerState.CLOSED
    assert breaker.allow() is True


def test_breaker_reopens_when_the_probe_fails() -> None:
    clock = FakeClock()
    breaker = CircuitBreaker(clock=clock)
    for _ in range(3):
        breaker.record_failure()
    clock.advance(15.0)
    assert breaker.state is BreakerState.HALF_OPEN
    assert breaker.allow() is True

    assert breaker.record_failure() is True
    assert breaker.state is BreakerState.OPEN
    assert breaker.trips == 2

    # A second cooldown starts from the failed probe.
    clock.advance(15.0)
    assert breaker.state is BreakerState.HALF_OPEN


def test_breaker_ignores_failures_outside_the_ten_second_window() -> None:
    clock = FakeClock()
    breaker = CircuitBreaker(clock=clock)

    breaker.record_failure()  # t = 0
    clock.advance(5.0)
    breaker.record_failure()  # t = 5
    clock.advance(11.0)
    breaker.record_failure()  # t = 16; the t = 0 failure has expired
    assert breaker.state is BreakerState.CLOSED  # only two inside the window

    breaker.record_failure()  # t = 16, second live failure
    assert breaker.state is BreakerState.CLOSED
    breaker.record_failure()  # t = 16, third live failure
    assert breaker.state is BreakerState.OPEN


def test_breaker_reset_returns_to_the_initial_state() -> None:
    breaker = CircuitBreaker()
    for _ in range(3):
        breaker.record_failure()
    breaker.reset()

    assert breaker.state is BreakerState.CLOSED
    assert breaker.snapshot() == {
        "name": "redis",
        "state": "closed",
        "failures": 0,
        "cooldown_seconds": 15.0,
    }


# -- GET /feed: Redis -> Postgres fallback -> Redis ---------------------------


async def _follow(client: httpx.AsyncClient, follower: dict, followee: dict) -> None:
    response = await client.post(
        f"/users/{followee['id']}/follow", json={"follower_id": follower["id"]}
    )
    assert response.status_code == 200, response.text


async def _post(client: httpx.AsyncClient, author: dict, body: str) -> dict:
    response = await client.post("/posts", json={"author_id": author["id"], "body": body})
    assert response.status_code == 201, response.text
    return response.json()


async def _paginate(
    client: httpx.AsyncClient, viewer_id: str, limit: int = 2
) -> tuple[list[str], list[str]]:
    """Walk the feed; return the ids in order and the X-Feed-Source of each page."""
    ids: list[str] = []
    sources: list[str] = []
    cursor = None
    for _ in range(20):
        params: dict[str, object] = {"viewer_id": viewer_id, "limit": limit}
        if cursor:
            params["cursor"] = cursor
        response = await client.get("/feed", params=params)
        assert response.status_code == 200, response.text
        sources.append(response.headers["X-Feed-Source"])
        page = response.json()
        ids.extend(item["id"] for item in page["items"])
        cursor = page["next_cursor"]
        if cursor is None:
            break
    assert cursor is None, "pagination must terminate"
    return ids, sources


async def test_feed_trips_open_falls_back_and_recovers(
    client: httpx.AsyncClient,
    db: asyncpg.Connection,
    kv: redis.Redis,
    flaky_redis: FlakyRedis,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = FakeClock()
    breaker = CircuitBreaker(clock=clock)
    monkeypatch.setattr(feed_module, "redis_breaker", breaker)

    viewer = await create_user(client, "viewer")
    author = await create_user(client, "author")
    await _follow(client, viewer, author)
    written = await _post(client, author, "breaker post")
    await drain_once(db, kv)

    # 1. Healthy: the breaker is CLOSED and the page comes from Redis.
    healthy = await client.get("/feed", params={"viewer_id": viewer["id"]})
    assert healthy.status_code == 200
    assert healthy.headers["X-Feed-Source"] == "redis"
    assert breaker.state is BreakerState.CLOSED
    assert [item["id"] for item in healthy.json()["items"]] == [written["id"]]

    # 2. Redis dies: the first two failures are tolerated, the third trips.
    flaky_redis.down = True
    for _ in range(2):
        response = await client.get("/feed", params={"viewer_id": viewer["id"]})
        assert response.status_code == 200
        assert response.headers["X-Feed-Source"] == "postgres-fallback"
        assert breaker.state is BreakerState.CLOSED

    tripped = await client.get("/feed", params={"viewer_id": viewer["id"]})
    assert tripped.status_code == 200
    assert tripped.headers["X-Feed-Source"] == "postgres-fallback"
    assert [item["id"] for item in tripped.json()["items"]] == [written["id"]]
    assert breaker.state is BreakerState.OPEN
    assert breaker.trips == 1

    # 3. While OPEN, Redis is never touched again (fail fast).
    reads_before = flaky_redis.feed_reads
    open_page = await client.get("/feed", params={"viewer_id": viewer["id"]})
    assert open_page.status_code == 200
    assert open_page.headers["X-Feed-Source"] == "postgres-fallback"
    assert flaky_redis.feed_reads == reads_before

    # 4. Still OPEN just before the 15 s cooldown ends.
    clock.advance(14.0)
    early = await client.get("/feed", params={"viewer_id": viewer["id"]})
    assert early.headers["X-Feed-Source"] == "postgres-fallback"
    assert breaker.state is BreakerState.OPEN

    # 5. Cooldown over: the request is the HALF_OPEN probe and Redis is healthy
    #    again, so the breaker closes and traffic returns to Redis.
    clock.advance(1.1)
    assert breaker.state is BreakerState.HALF_OPEN
    flaky_redis.down = False
    recovered = await client.get("/feed", params={"viewer_id": viewer["id"]})
    assert recovered.status_code == 200
    assert recovered.headers["X-Feed-Source"] == "redis"
    assert [item["id"] for item in recovered.json()["items"]] == [written["id"]]
    assert breaker.state is BreakerState.CLOSED


async def test_fallback_reopens_after_a_failed_probe(
    client: httpx.AsyncClient,
    flaky_redis: FlakyRedis,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = FakeClock()
    breaker = CircuitBreaker(clock=clock)
    monkeypatch.setattr(feed_module, "redis_breaker", breaker)

    viewer = await create_user(client, "viewer")
    flaky_redis.down = True
    for _ in range(3):
        assert (
            await client.get("/feed", params={"viewer_id": viewer["id"]})
        ).status_code == 200
    assert breaker.state is BreakerState.OPEN

    clock.advance(15.0)
    probed = await client.get("/feed", params={"viewer_id": viewer["id"]})
    assert probed.status_code == 200
    assert probed.headers["X-Feed-Source"] == "postgres-fallback"
    assert breaker.state is BreakerState.OPEN
    assert breaker.trips == 2


async def test_fallback_pages_identically_to_redis(
    client: httpx.AsyncClient,
    db: asyncpg.Connection,
    kv: redis.Redis,
    flaky_redis: FlakyRedis,
) -> None:
    viewer = await create_user(client, "viewer")
    author = await create_user(client, "author")
    celebrity = await create_user(client, "celebrity")
    await db.execute(
        "UPDATE users SET follower_count = $1 WHERE id = $2",
        get_settings().fanout_threshold,
        celebrity["id"],
    )
    await _follow(client, viewer, author)
    await _follow(client, viewer, celebrity)

    created = {(await _post(client, author, f"ordinary {n}"))["id"] for n in range(4)}
    created |= {(await _post(client, celebrity, f"viral {n}"))["id"] for n in range(3)}
    await drain_once(db, kv)

    redis_ids, redis_sources = await _paginate(client, viewer["id"])
    assert redis_sources == ["redis"] * len(redis_sources)
    assert set(redis_ids) == created

    flaky_redis.down = True
    fallback_ids, fallback_sources = await _paginate(client, viewer["id"])

    assert fallback_sources[0] == "postgres-fallback"
    assert set(fallback_sources) == {"postgres-fallback"}
    assert fallback_ids == redis_ids, "both sources must page the same posts in the same order"


async def test_fallback_hides_soft_deleted_posts_and_keeps_keyset_order(
    client: httpx.AsyncClient,
    db: asyncpg.Connection,
    kv: redis.Redis,
    flaky_redis: FlakyRedis,
) -> None:
    viewer = await create_user(client, "viewer")
    author = await create_user(client, "author")
    await _follow(client, viewer, author)
    kept = [await _post(client, author, f"kept {n}") for n in range(3)]
    removed = await _post(client, author, "removed")
    assert (await client.delete(f"/posts/{removed['id']}")).status_code == 204

    flaky_redis.down = True
    response = await client.get("/feed", params={"viewer_id": viewer["id"]})

    assert response.status_code == 200
    assert response.headers["X-Feed-Source"] == "postgres-fallback"
    ids = [item["id"] for item in response.json()["items"]]
    assert ids == sorted((row["id"] for row in kept), reverse=True)
    assert removed["id"] not in ids
