"""Phase 06 tests: atomic Lua token bucket on GET /feed and POST /posts."""

from __future__ import annotations

import asyncio
from collections import Counter

import httpx
import pytest
from conftest import create_user

from app.shared.config import get_settings


def small_bucket(monkeypatch: pytest.MonkeyPatch, capacity: int, refill: float) -> None:
    """Shrink the shared settings so a test can empty a bucket."""
    settings = get_settings()
    monkeypatch.setattr(settings, "rate_limit_capacity", capacity)
    monkeypatch.setattr(settings, "rate_limit_refill_per_second", refill)


async def test_hundred_concurrent_requests_leave_twenty_tokens(
    client: httpx.AsyncClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    viewer = await create_user(client, "viewer")
    # 0.001 tokens/s: no measurable refill while the burst is in flight.
    small_bucket(monkeypatch, capacity=20, refill=0.001)

    responses = await asyncio.gather(
        *(
            client.get("/feed", params={"viewer_id": viewer["id"]})
            for _ in range(100)
        )
    )

    codes = Counter(response.status_code for response in responses)
    assert codes[200] == 20, f"exactly 20 requests must pass, got {codes}"
    assert codes[429] == 80, f"the other 80 must be rejected, got {codes}"

    rejected = [response for response in responses if response.status_code == 429]
    for response in rejected:
        assert response.json()["detail"] == "rate limit exceeded"
        assert int(response.headers["Retry-After"]) >= 1


async def test_rejected_requests_are_not_handled(
    client: httpx.AsyncClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A 429 must come from the limiter, not from a half-run handler."""
    viewer = await create_user(client, "viewer")
    small_bucket(monkeypatch, capacity=1, refill=0.001)

    first = await client.get("/feed", params={"viewer_id": viewer["id"]})
    second = await client.get("/feed", params={"viewer_id": viewer["id"]})

    assert first.status_code == 200
    assert int(first.headers["X-DB-Queries"]) >= 1  # the handler really ran
    assert second.status_code == 429
    assert second.headers["X-DB-Queries"] == "0"  # the handler never ran


async def test_bucket_refills_over_time(
    client: httpx.AsyncClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    viewer = await create_user(client, "viewer")
    small_bucket(monkeypatch, capacity=2, refill=20.0)

    allowed = [
        (await client.get("/feed", params={"viewer_id": viewer["id"]})).status_code
        for _ in range(2)
    ]
    rejected = await client.get("/feed", params={"viewer_id": viewer["id"]})
    await asyncio.sleep(0.15)  # 20 tokens/s x 0.15 s = 3 tokens
    refilled = await client.get("/feed", params={"viewer_id": viewer["id"]})

    assert allowed == [200, 200]
    assert rejected.status_code == 429
    assert refilled.status_code == 200


async def test_each_viewer_has_its_own_bucket(
    client: httpx.AsyncClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    first = await create_user(client, "first")
    second = await create_user(client, "second")
    small_bucket(monkeypatch, capacity=1, refill=0.001)

    used_up = await client.get("/feed", params={"viewer_id": first["id"]})
    still_fine = await client.get("/feed", params={"viewer_id": second["id"]})

    assert used_up.status_code == 200
    assert still_fine.status_code == 200, "one viewer's burst must not block another's"


async def test_post_endpoint_is_limited_too(
    client: httpx.AsyncClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    author = await create_user(client, "author")
    small_bucket(monkeypatch, capacity=2, refill=0.001)

    created = [
        await client.post("/posts", json={"author_id": author["id"], "body": f"post {i}"})
        for i in range(3)
    ]

    assert [response.status_code for response in created] == [201, 201, 429]


async def test_bypass_token_and_disabled_limiter_skip_the_bucket(
    client: httpx.AsyncClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    viewer = await create_user(client, "viewer")
    settings = get_settings()
    small_bucket(monkeypatch, capacity=1, refill=0.001)
    monkeypatch.setattr(settings, "rate_limit_bypass_token", "let-me-in")

    # Spend the only token first, then check that only the real bypass works.
    normal = await client.get("/feed", params={"viewer_id": viewer["id"]})
    bypassed = await client.get(
        "/feed",
        params={"viewer_id": viewer["id"]},
        headers={"X-RateLimit-Bypass": "let-me-in"},
    )
    wrong_bypass = await client.get(
        "/feed",
        params={"viewer_id": viewer["id"]},
        headers={"X-RateLimit-Bypass": "guess"},
    )
    monkeypatch.setattr(settings, "rate_limit_enabled", False)
    disabled = [
        await client.get("/feed", params={"viewer_id": viewer["id"]}) for _ in range(3)
    ]

    assert normal.status_code == 200
    assert bypassed.status_code == 200
    assert wrong_bypass.status_code == 429
    assert {response.status_code for response in disabled} == {200}
