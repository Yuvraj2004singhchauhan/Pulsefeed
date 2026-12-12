"""Rebuild Redis timelines from the Postgres dataset.

Usage: uv run python scripts/backfill_timelines.py [--no-reset]

Phase 03 fans out new posts through the stream, but the rows created by
``scripts/seed.py`` predate the worker. This rebuilds the same keys the worker
writes (``author_posts:<author>`` and ``timeline:<follower>``, trimmed to the
configured length) with a bulk pass: the follow graph is read once, ordered by
``followee_id``, and every follower gets one grouped ``ZADD`` plus one trim per
batch of posts. Authors over ``fanout_threshold`` are skipped, exactly like the
worker, so their posts are merged at read time. Existing keys are dropped first
by default.
"""

from __future__ import annotations

import argparse
import asyncio
import sys
import time
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import asyncpg  # noqa: E402

from app.shared.config import get_settings  # noqa: E402
from app.shared.kv import close_kv, init_kv  # noqa: E402
from app.shared.logger import configure_logging  # noqa: E402
from app.shared.ulid_gen import ulid_timestamp_ms  # noqa: E402

EDGE_BATCH = 50_000
PIPELINE_COMMANDS = 5_000
KEY_PATTERNS = ("timeline:*", "author_posts:*")


def author_key(author_id: str) -> str:
    return f"author_posts:{author_id}"


def timeline_key(user_id: str) -> str:
    return f"timeline:{user_id}"


async def _delete_keys(kv, pattern: str) -> int:
    removed = 0
    batch: list[str] = []
    async for key in kv.scan_iter(match=pattern, count=1_000):
        batch.append(key)
        if len(batch) == 1_000:
            removed += await kv.unlink(*batch)
            batch.clear()
    if batch:
        removed += await kv.unlink(*batch)
    return removed


async def backfill(database_url: str, reset: bool) -> None:
    settings = get_settings()
    max_length = settings.timeline_max_length
    pool = await asyncpg.create_pool(dsn=database_url, min_size=1, max_size=4)
    kv = init_kv()

    started = time.perf_counter()
    done = 0
    timelines = 0
    try:
        if reset:
            for pattern in KEY_PATTERNS:
                removed = await _delete_keys(kv, pattern)
                print(f"reset       {removed:>9,} keys matching {pattern}")

        # posts grouped per author, newest last (ULID order)
        posts = await pool.fetch("SELECT id, author_id FROM posts ORDER BY id")
        scores = {row["id"]: ulid_timestamp_ms(row["id"]) for row in posts}
        by_author: dict[str, list[str]] = defaultdict(list)
        for row in posts:
            by_author[row["author_id"]].append(row["id"])

        pipe = kv.pipeline(transaction=False)
        commands = 0
        for author_id, post_ids in by_author.items():
            pipe.zadd(author_key(author_id), {pid: scores[pid] for pid in post_ids})
            commands += 1
            if commands >= PIPELINE_COMMANDS:
                await pipe.execute()
                pipe = kv.pipeline(transaction=False)
                commands = 0
        if commands:
            await pipe.execute()
        print(f"authors     {len(by_author):>9,} author_posts keys from {len(posts):,} posts")

        celebrities = {
            row["id"]
            for row in await pool.fetch(
                "SELECT id FROM users WHERE follower_count >= $1",
                settings.fanout_threshold,
            )
        }
        skipped = 0

        # one pass over the follow graph, ordered by followee so each follower
        # gets a single grouped ZADD per author
        last_followee = ""
        last_follower = ""
        pipe = kv.pipeline(transaction=False)
        commands = 0
        while True:
            rows = await pool.fetch(
                """
                SELECT followee_id, follower_id
                  FROM follows
                 WHERE (followee_id, follower_id) > ($1, $2)
                 ORDER BY followee_id, follower_id
                 LIMIT $3
                """,
                last_followee,
                last_follower,
                EDGE_BATCH,
            )
            if not rows:
                break
            for row in rows:
                if row["followee_id"] in celebrities:
                    skipped += 1
                    continue
                author_posts = by_author.get(row["followee_id"])
                if not author_posts:
                    continue
                key = timeline_key(row["follower_id"])
                pipe.zadd(key, {pid: scores[pid] for pid in author_posts})
                pipe.zremrangebyrank(key, 0, -(max_length + 1))
                commands += 2
                timelines += 1
                if commands >= PIPELINE_COMMANDS:
                    await pipe.execute()
                    pipe = kv.pipeline(transaction=False)
                    commands = 0
            done += len(rows)
            last = rows[-1]
            last_followee, last_follower = last["followee_id"], last["follower_id"]
            print(
                f"follows     {done:>9,} edges -> {timelines:>9,} timeline writes "
                f"in {time.perf_counter() - started:5.1f}s"
            )
        if commands:
            await pipe.execute()
    finally:
        await pool.close()
        await close_kv()

    print(
        f"backfilled  {len(posts):,} posts, {done:,} edges -> {timelines:,} timeline writes "
        f"(trim {max_length}, {skipped:,} celebrity edges merged on read) "
        f"in {time.perf_counter() - started:.1f}s"
    )


def main() -> int:
    configure_logging("WARNING")
    parser = argparse.ArgumentParser(description="Rebuild Redis timelines from Postgres")
    parser.add_argument("--database-url", default=None, help="override DATABASE_URL")
    parser.add_argument(
        "--no-reset", action="store_true", help="keep existing timeline keys instead of dropping them"
    )
    args = parser.parse_args()

    asyncio.run(
        backfill(args.database_url or get_settings().database_url, reset=not args.no_reset)
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
