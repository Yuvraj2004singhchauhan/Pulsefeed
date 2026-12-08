"""Phase 01 integration tests: users, idempotent follows, soft deletes."""

from __future__ import annotations

import asyncio

import asyncpg
import httpx
import pytest
from conftest import create_user


async def follower_count(db: asyncpg.Connection, user_id: str) -> int:
    return await db.fetchval("SELECT follower_count FROM users WHERE id = $1", user_id)


async def edge_count(db: asyncpg.Connection, follower_id: str, followee_id: str) -> int:
    return await db.fetchval(
        "SELECT COUNT(*) FROM follows WHERE follower_id = $1 AND followee_id = $2",
        follower_id,
        followee_id,
    )


# --------------------------------------------------------------------------- users


async def test_create_user_returns_ulid_and_zero_followers(client: httpx.AsyncClient) -> None:
    user = await create_user(client, "ada")

    assert len(user["id"]) == 26  # ULID
    assert user["handle"] == "ada"
    assert user["follower_count"] == 0
    assert user["created_at"]


async def test_duplicate_handle_is_rejected(client: httpx.AsyncClient) -> None:
    await create_user(client, "ada")

    response = await client.post("/users", json={"handle": "ada", "display_name": "Ada Again"})

    assert response.status_code == 409
    assert "ada" in response.json()["detail"]


# -------------------------------------------------------------------------- follows


async def test_follow_is_idempotent(
    client: httpx.AsyncClient, db: asyncpg.Connection
) -> None:
    follower = await create_user(client, "follower")
    followee = await create_user(client, "followee")

    first = await client.post(f"/users/{followee['id']}/follow", json={"follower_id": follower["id"]})
    second = await client.post(f"/users/{followee['id']}/follow", json={"follower_id": follower["id"]})

    assert first.status_code == 200
    assert first.json()["following"] is True
    assert first.json()["follower_count"] == 1
    assert second.status_code == 200
    assert second.json()["following"] is False, "replayed follow must not insert again"
    assert second.json()["follower_count"] == 1, "replayed follow must not double-count"
    assert await edge_count(db, follower["id"], followee["id"]) == 1
    assert await follower_count(db, followee["id"]) == 1


async def test_follower_count_tracks_multiple_followers(
    client: httpx.AsyncClient, db: asyncpg.Connection
) -> None:
    target = await create_user(client, "target")
    followers = [await create_user(client, f"fan{i}") for i in range(3)]

    for fan in followers:
        await client.post(f"/users/{target['id']}/follow", json={"follower_id": fan["id"]})

    assert await follower_count(db, target["id"]) == 3

    response = await client.request(
        "DELETE", f"/users/{target['id']}/follow", json={"follower_id": followers[0]["id"]}
    )

    assert response.status_code == 200
    assert response.json()["following"] is False
    assert response.json()["follower_count"] == 2
    assert await follower_count(db, target["id"]) == 2


async def test_unfollow_is_idempotent_and_never_negative(
    client: httpx.AsyncClient, db: asyncpg.Connection
) -> None:
    follower = await create_user(client, "follower")
    followee = await create_user(client, "followee")
    await client.post(f"/users/{followee['id']}/follow", json={"follower_id": follower["id"]})

    for _ in range(2):
        response = await client.request(
            "DELETE", f"/users/{followee['id']}/follow", json={"follower_id": follower["id"]}
        )
        assert response.status_code == 200

    assert response.json()["follower_count"] == 0
    assert await follower_count(db, followee["id"]) == 0
    assert await edge_count(db, follower["id"], followee["id"]) == 0


async def test_concurrent_follows_count_exactly(
    client: httpx.AsyncClient, db: asyncpg.Connection
) -> None:
    target = await create_user(client, "popular")
    followers = [await create_user(client, f"racer{i:02d}") for i in range(20)]

    responses = await asyncio.gather(
        *(
            client.post(f"/users/{target['id']}/follow", json={"follower_id": fan["id"]})
            for fan in followers
        )
    )

    assert {r.status_code for r in responses} == {200}
    assert max(r.json()["follower_count"] for r in responses) == 20
    assert await follower_count(db, target["id"]) == 20
    assert await db.fetchval(
        "SELECT COUNT(*) FROM follows WHERE followee_id = $1", target["id"]
    ) == 20


async def test_follow_unknown_user_returns_404(client: httpx.AsyncClient) -> None:
    user = await create_user(client, "ada")

    response = await client.post("/users/NOPE/follow", json={"follower_id": user["id"]})

    assert response.status_code == 404


async def test_cannot_follow_self(client: httpx.AsyncClient) -> None:
    user = await create_user(client, "ada")

    response = await client.post(f"/users/{user['id']}/follow", json={"follower_id": user["id"]})

    assert response.status_code == 400


# ---------------------------------------------------------------------------- posts


async def test_create_post_and_soft_delete(
    client: httpx.AsyncClient, db: asyncpg.Connection
) -> None:
    author = await create_user(client, "author")

    created = await client.post("/posts", json={"author_id": author["id"], "body": "hello world"})
    assert created.status_code == 201
    post = created.json()
    assert len(post["id"]) == 26
    assert post["deleted_at"] is None

    deleted = await client.delete(f"/posts/{post['id']}")
    assert deleted.status_code == 204

    row = await db.fetchrow("SELECT body, deleted_at FROM posts WHERE id = $1", post["id"])
    assert row is not None, "soft delete must keep the row"
    assert row["body"] == "hello world"
    assert row["deleted_at"] is not None

    repeat = await client.delete(f"/posts/{post['id']}")
    assert repeat.status_code == 204, "deleting twice stays a no-op"


async def test_delete_unknown_post_returns_404(client: httpx.AsyncClient) -> None:
    response = await client.delete("/posts/NOPE")

    assert response.status_code == 404


async def test_create_post_for_unknown_author_returns_404(client: httpx.AsyncClient) -> None:
    response = await client.post("/posts", json={"author_id": "NOPE", "body": "orphan"})

    assert response.status_code == 404


@pytest.mark.parametrize("body", ["", "x" * 5001])
async def test_post_body_length_is_validated(client: httpx.AsyncClient, body: str) -> None:
    author = await create_user(client, "author")

    response = await client.post("/posts", json={"author_id": author["id"], "body": body})

    assert response.status_code == 422
