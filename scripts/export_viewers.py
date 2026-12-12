"""Export real seeded viewer ids for the k6 feed load tests.

Usage: uv run python scripts/export_viewers.py [--limit N] [--database-url URL]

Writes ``loadtest/viewers.json``: a JSON array of user ids that follow at least
ten accounts, so the feed has enough posts to paginate through. Also writes
``loadtest/celebrity.json`` with the seeded celebrity account and a sample of
its followers, used by the Phase 04 viral load test. Both files are kept out of
git because they are derived from whatever dataset ``make seed`` produced.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import asyncpg  # noqa: E402

from app.shared.config import get_settings  # noqa: E402

OUTPUT = Path(__file__).resolve().parents[1] / "loadtest" / "viewers.json"
CELEBRITY_OUTPUT = Path(__file__).resolve().parents[1] / "loadtest" / "celebrity.json"
MIN_FOLLOWEES = 10
CELEBRITY_FOLLOWER_SAMPLE = 100


async def export_celebrity(
    database_url: str, sample: int
) -> tuple[dict | None, int]:
    conn = await asyncpg.connect(database_url)
    try:
        celebrity = await conn.fetchrow(
            "SELECT id, follower_count FROM users WHERE handle = 'celebrity'"
        )
        if celebrity is None:
            return None, 0
        followers = await conn.fetch(
            """
            SELECT follower_id
              FROM follows
             WHERE followee_id = $1
             ORDER BY follower_id
             LIMIT $2
            """,
            celebrity["id"],
            sample,
        )
        # The worker pages followers in ascending id order, so this follower is
        # written last: polling its feed measures the full fanout stall.
        last_follower = await conn.fetchval(
            """
            SELECT follower_id
              FROM follows
             WHERE followee_id = $1
             ORDER BY follower_id DESC
             LIMIT 1
            """,
            celebrity["id"],
        )
    finally:
        await conn.close()
    return {
        "celebrity_id": celebrity["id"],
        "follower_count": celebrity["follower_count"],
        "followers": [row["follower_id"] for row in followers],
        "last_follower": last_follower,
    }, celebrity["follower_count"]


async def export(database_url: str, limit: int) -> list[str]:
    conn = await asyncpg.connect(database_url)
    try:
        rows = await conn.fetch(
            """
            SELECT follower_id
              FROM follows
             GROUP BY follower_id
            HAVING COUNT(*) >= $1
             ORDER BY follower_id
             LIMIT $2
            """,
            MIN_FOLLOWEES,
            limit,
        )
    finally:
        await conn.close()
    return [row["follower_id"] for row in rows]


def main() -> int:
    parser = argparse.ArgumentParser(description="Export k6 viewer ids")
    parser.add_argument("--limit", type=int, default=200)
    parser.add_argument("--database-url", default=None)
    args = parser.parse_args()

    viewers = asyncio.run(export(args.database_url or get_settings().database_url, args.limit))
    if len(viewers) < args.limit:
        print(f"warning: only {len(viewers)} viewers with >= {MIN_FOLLOWEES} followees found")

    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT.write_text(json.dumps(viewers), encoding="utf-8")
    print(f"wrote {len(viewers)} viewer ids to {OUTPUT.relative_to(OUTPUT.parents[1])}")

    database_url = args.database_url or get_settings().database_url
    celebrity, follower_count = asyncio.run(
        export_celebrity(database_url, CELEBRITY_FOLLOWER_SAMPLE)
    )
    if celebrity is None:
        print("warning: no user with handle 'celebrity'; run `make seed` first")
        return 0
    CELEBRITY_OUTPUT.write_text(json.dumps(celebrity), encoding="utf-8")
    print(
        f"wrote celebrity {celebrity['celebrity_id']} ({follower_count:,} followers) to "
        f"{CELEBRITY_OUTPUT.relative_to(CELEBRITY_OUTPUT.parents[1])}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
