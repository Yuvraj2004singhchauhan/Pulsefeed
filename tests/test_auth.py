"""Phase 06 tests: JWT register/login and off-loop Argon2 hashing."""

from __future__ import annotations

import asyncio
from time import perf_counter

import httpx
import jwt
import pytest

from app.shared.config import get_settings
from app.shared.security import hash_password

PASSWORD = "correct-horse-battery"


async def register(
    client: httpx.AsyncClient,
    handle: str = "ada",
    password: str = PASSWORD,
    display_name: str | None = None,
) -> dict:
    response = await client.post(
        "/auth/register",
        json={
            "handle": handle,
            "display_name": display_name or handle.title(),
            "password": password,
        },
    )
    assert response.status_code == 201, response.text
    return response.json()


def bearer(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


# ------------------------------------------------------------------------- register


async def test_register_returns_a_signed_token(client: httpx.AsyncClient) -> None:
    body = await register(client, "ada")

    settings = get_settings()
    assert body["token_type"] == "bearer"
    assert body["expires_in"] == settings.jwt_ttl_seconds
    assert body["user"]["handle"] == "ada"
    assert body["user"]["follower_count"] == 0

    claims = jwt.decode(
        body["access_token"], settings.jwt_secret, algorithms=[settings.jwt_algorithm]
    )
    assert claims["sub"] == body["user"]["id"]
    assert claims["handle"] == "ada"
    assert claims["exp"] > claims["iat"]


async def test_register_rejects_duplicate_handle(client: httpx.AsyncClient) -> None:
    await register(client, "ada")

    response = await client.post(
        "/auth/register",
        json={"handle": "ada", "display_name": "Ada Again", "password": PASSWORD},
    )

    assert response.status_code == 409
    assert "ada" in response.json()["detail"]


async def test_register_rejects_short_password(client: httpx.AsyncClient) -> None:
    response = await client.post(
        "/auth/register",
        json={"handle": "ada", "display_name": "Ada", "password": "short"},
    )

    assert response.status_code == 422


# ----------------------------------------------------------------------------- login


async def test_login_returns_a_token_for_the_same_user(client: httpx.AsyncClient) -> None:
    registered = await register(client, "ada")

    response = await client.post("/auth/login", json={"handle": "ada", "password": PASSWORD})

    assert response.status_code == 200
    body = response.json()
    assert body["user"]["id"] == registered["user"]["id"]
    settings = get_settings()
    claims = jwt.decode(
        body["access_token"], settings.jwt_secret, algorithms=[settings.jwt_algorithm]
    )
    assert claims["sub"] == registered["user"]["id"]


async def test_login_rejects_wrong_password_and_unknown_handle(
    client: httpx.AsyncClient,
) -> None:
    await register(client, "ada")

    wrong_password = await client.post(
        "/auth/login", json={"handle": "ada", "password": "not-the-password"}
    )
    unknown_handle = await client.post(
        "/auth/login", json={"handle": "nobody", "password": PASSWORD}
    )

    assert wrong_password.status_code == 401
    assert unknown_handle.status_code == 401
    # The same body for both cases: nothing says whether the handle exists.
    assert wrong_password.json() == unknown_handle.json()
    assert wrong_password.headers["www-authenticate"] == "Bearer"


async def test_users_without_a_password_cannot_log_in(
    client: httpx.AsyncClient,
) -> None:
    response = await client.post(
        "/users", json={"handle": "legacy", "display_name": "Legacy"}
    )
    assert response.status_code == 201

    login = await client.post(
        "/auth/login", json={"handle": "legacy", "password": PASSWORD}
    )

    assert login.status_code == 401


# ------------------------------------------------------------- token on the API


async def test_bearer_token_identifies_the_post_author(client: httpx.AsyncClient) -> None:
    body = await register(client, "ada")

    response = await client.post(
        "/posts", json={"body": "written with a token"}, headers=bearer(body["access_token"])
    )

    assert response.status_code == 201
    assert response.json()["author_id"] == body["user"]["id"]


async def test_bearer_token_selects_the_feed_viewer(client: httpx.AsyncClient) -> None:
    body = await register(client, "ada")

    with_token = await client.get("/feed", headers=bearer(body["access_token"]))
    with_viewer = await client.get("/feed", params={"viewer_id": body["user"]["id"]})
    without_anything = await client.get("/feed")

    assert with_token.status_code == 200
    assert with_token.json()["items"] == []
    assert with_viewer.json() == with_token.json()
    assert without_anything.status_code == 422


async def test_invalid_token_is_rejected(client: httpx.AsyncClient) -> None:
    response = await client.get("/feed", headers={"Authorization": "Bearer not-a-token"})

    assert response.status_code == 401


async def test_explicit_viewer_id_still_works_without_a_token(
    client: httpx.AsyncClient,
) -> None:
    """Phase 02-05 clients pass viewer_id only; that must keep working."""
    response = await client.get("/feed", params={"viewer_id": "01UNKNOWN"})

    assert response.status_code == 200
    assert response.json()["items"] == []


# ------------------------------------------------------------------ event loop


async def test_password_hashing_does_not_block_the_event_loop(
    client: httpx.AsyncClient,
) -> None:
    await register(client, "ada")
    login = {"handle": "ada", "password": PASSWORD}
    headers = {"Content-Type": "application/json"}

    # One Argon2 verification, in a worker thread, is the reference cost.
    started = perf_counter()
    await asyncio.to_thread(hash_password, PASSWORD)
    hash_ms = (perf_counter() - started) * 1000

    # A heartbeat task measures how long the loop ever goes without a turn. If
    # the hashing ran on the loop, one heartbeat gap would be a whole hash.
    gaps: list[float] = []
    stop = asyncio.Event()

    async def heartbeat() -> None:
        last = perf_counter()
        while not stop.is_set():
            await asyncio.sleep(0.001)
            now = perf_counter()
            gaps.append((now - last) * 1000)
            last = now

    ticker = asyncio.create_task(heartbeat())
    await asyncio.sleep(0.01)  # let the ticker settle
    responses = await asyncio.gather(
        *(client.post("/auth/login", json=login, headers=headers) for _ in range(8))
    )
    stop.set()
    await ticker

    assert {response.status_code for response in responses} == {200}
    assert len(gaps) > 20, "the loop must keep turning during the logins"
    assert max(gaps) < hash_ms / 2, (
        f"event loop stalled for {max(gaps):.1f} ms while hashing ({hash_ms:.1f} ms per hash)"
    )


@pytest.mark.parametrize("attempts", [3])
async def test_concurrent_logins_all_succeed(
    client: httpx.AsyncClient, attempts: int
) -> None:
    await register(client, "ada")
    login = {"handle": "ada", "password": PASSWORD}

    responses = await asyncio.gather(
        *(client.post("/auth/login", json=login) for _ in range(attempts))
    )

    assert {response.status_code for response in responses} == {200}
