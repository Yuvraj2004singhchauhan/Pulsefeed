"""Phase 02 integration tests: keyset-paginated pull feed and response headers."""

from __future__ import annotations

import httpx
import pytest
from conftest import create_user


async def follow(client: httpx.AsyncClient, follower: dict, followee: dict) -> None:
    response = await client.post(
        f"/users/{followee['id']}/follow", json={"follower_id": follower["id"]}
    )
    assert response.status_code == 200, response.text


async def post(client: httpx.AsyncClient, author: dict, body: str) -> dict:
    response = await client.post("/posts", json={"author_id": author["id"], "body": body})
    assert response.status_code == 201, response.text
    return response.json()


async def test_feed_contains_only_followed_authors(client: httpx.AsyncClient) -> None:
    viewer = await create_user(client, "viewer")
    author = await create_user(client, "author")
    stranger = await create_user(client, "stranger")
    await follow(client, viewer, author)
    await post(client, author, "followed post")
    await post(client, stranger, "stranger post")

    response = await client.get("/feed", params={"viewer_id": viewer["id"]})

    assert response.status_code == 200
    body = response.json()
    assert [item["body"] for item in body["items"]] == ["followed post"]
    assert body["items"][0]["author"] == {
        "id": author["id"],
        "handle": "author",
        "display_name": "Author",
    }
    assert body["next_cursor"] is None


async def test_feed_is_ordered_newest_first(client: httpx.AsyncClient) -> None:
    viewer = await create_user(client, "viewer")
    author = await create_user(client, "author")
    await follow(client, viewer, author)
    created = [await post(client, author, f"post {n}") for n in range(3)]

    response = await client.get("/feed", params={"viewer_id": viewer["id"]})
    items = response.json()["items"]

    ids = [item["id"] for item in items]
    assert ids == sorted(ids, reverse=True)
    assert set(ids) == {row["id"] for row in created}


async def test_feed_keyset_pagination_has_no_gaps_or_duplicates(
    client: httpx.AsyncClient,
) -> None:
    viewer = await create_user(client, "viewer")
    author = await create_user(client, "author")
    await follow(client, viewer, author)
    created = {(await post(client, author, f"post {n}"))["id"] for n in range(5)}

    seen: list[str] = []
    cursor = None
    for _ in range(10):
        params = {"viewer_id": viewer["id"], "limit": 2}
        if cursor:
            params["cursor"] = cursor
        page = (await client.get("/feed", params=params)).json()
        assert len(page["items"]) <= 2
        seen.extend(item["id"] for item in page["items"])
        cursor = page["next_cursor"]
        if cursor is None:
            break

    assert cursor is None, "pagination must terminate"
    assert len(seen) == len(set(seen)), "a post must not appear on two pages"
    assert set(seen) == created


async def test_feed_hides_soft_deleted_posts(client: httpx.AsyncClient) -> None:
    viewer = await create_user(client, "viewer")
    author = await create_user(client, "author")
    await follow(client, viewer, author)
    kept = await post(client, author, "kept")
    removed = await post(client, author, "removed")
    assert (await client.delete(f"/posts/{removed['id']}")).status_code == 204

    response = await client.get("/feed", params={"viewer_id": viewer["id"]})

    assert [item["id"] for item in response.json()["items"]] == [kept["id"]]


async def test_feed_for_unknown_viewer_is_empty(client: httpx.AsyncClient) -> None:
    response = await client.get("/feed", params={"viewer_id": "01UNKNOWN"})

    assert response.status_code == 200
    assert response.json() == {"items": [], "next_cursor": None}


@pytest.mark.parametrize("path", ["/feed", "/users/NOPE/follow"])
async def test_response_headers_are_always_present(
    client: httpx.AsyncClient, path: str
) -> None:
    response = await client.get(path, params={"viewer_id": "x"})

    assert "X-Response-Time-Ms" in response.headers
    assert float(response.headers["X-Response-Time-Ms"]) >= 0
    assert "X-DB-Queries" in response.headers


async def test_feed_reports_exactly_one_database_query(client: httpx.AsyncClient) -> None:
    viewer = await create_user(client, "viewer")

    response = await client.get("/feed", params={"viewer_id": viewer["id"]})

    assert response.headers["X-DB-Queries"] == "1"


@pytest.mark.parametrize("limit", [0, 101])
async def test_feed_limit_is_validated(client: httpx.AsyncClient, limit: int) -> None:
    response = await client.get("/feed", params={"viewer_id": "x", "limit": limit})

    assert response.status_code == 422
