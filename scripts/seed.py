"""Bulk-seed PulseFeed with a power-law social graph using asyncpg COPY.

Usage: uv run python scripts/seed.py [--users N] [--edges N]

Loads (by default):
  * 100,000 regular users + one celebrity account
  * 1,000,000 follow edges, power-law (Zipf) distributed
  * exactly 100,000 followers for the celebrity
  * one post per user plus a handful of celebrity posts

The load runs inside one transaction with every index and constraint dropped and
rebuilt afterwards (a sorted index build is far cheaper than a million
incremental inserts; a failure rolls the whole load back). ``follower_count`` is
counted while the edges are generated, and the load finishes by cross-checking
every counter against the ``follows`` table, failing if any row drifted.
"""

from __future__ import annotations

import argparse
import asyncio
import bisect
import random
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import asyncpg  # noqa: E402

from app.shared.config import get_settings  # noqa: E402

CROCKFORD = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
DEFAULT_USERS = 100_000
DEFAULT_EDGES = 1_000_000
CELEBRITY_FOLLOWERS = 100_000
CELEBRITY_POSTS = 20
ZIPF_EXPONENT = 1.2

# Every index and constraint is dropped for the load and rebuilt afterwards: a
# sorted index build is several times cheaper than incremental maintenance.
DROP_INDEXES = (
    "ALTER TABLE users DROP CONSTRAINT IF EXISTS users_handle_key",
    "ALTER TABLE follows DROP CONSTRAINT IF EXISTS follows_pkey",
    "DROP INDEX IF EXISTS idx_follows_by_followee",
    "ALTER TABLE posts DROP CONSTRAINT IF EXISTS posts_author_id_fkey",
    "ALTER TABLE posts DROP CONSTRAINT IF EXISTS posts_pkey",
    "DROP INDEX IF EXISTS idx_posts_by_author",
)

CREATE_INDEXES = (
    "ALTER TABLE users ADD CONSTRAINT users_handle_key UNIQUE (handle)",
    "ALTER TABLE follows ADD CONSTRAINT follows_pkey PRIMARY KEY (follower_id, followee_id)",
    # Wide text keys with few duplicates: B-tree deduplication costs more than it saves.
    "CREATE INDEX idx_follows_by_followee ON follows (followee_id, follower_id) "
    "WITH (deduplicate_items = off)",
    "ALTER TABLE posts ADD CONSTRAINT posts_pkey PRIMARY KEY (id)",
    "CREATE INDEX idx_posts_by_author ON posts (author_id, created_at DESC)",
    "ALTER TABLE posts ADD CONSTRAINT posts_author_id_fkey "
    "FOREIGN KEY (author_id) REFERENCES users(id)",
)


def _encode(value: int, length: int) -> str:
    """Encode ``value`` as Crockford base32, zero-padded to ``length`` chars."""
    chars = []
    for _ in range(length):
        chars.append(CROCKFORD[value & 31])
        value >>= 5
    return "".join(reversed(chars))


def ulid_at(timestamp_ms: int, suffix: int) -> str:
    """Build a ULID from an explicit millisecond timestamp and 80-bit suffix.

    Cheaper than ``str(ULID())`` per row and monotonic when the suffix follows
    insertion order, which keeps ids sortable by creation time.
    """
    return _encode(timestamp_ms, 10) + _encode(suffix, 16)


def zipf_cumulative(count: int) -> tuple[list[float], float]:
    """Cumulative weights for a Zipf distribution over ``count`` ranks."""
    cumulative: list[float] = []
    total = 0.0
    for rank in range(count):
        total += 1.0 / (rank + 1) ** ZIPF_EXPONENT
        cumulative.append(total)
    return cumulative, total


def build_users(count: int, start_ms: int) -> list[tuple[str, str, str]]:
    """``count`` regular users: (id, handle, display_name)."""
    return [
        (ulid_at(start_ms, index), f"user_{index:06d}", f"User {index:06d}")
        for index in range(count)
    ]


async def _copy(conn: asyncpg.Connection, table: str, columns: list[str], records: list) -> None:
    await conn.copy_records_to_table(table, records=records, columns=columns)


async def seed(database_url: str, users: int, edges: int) -> None:
    started = time.perf_counter()
    now = datetime.now(timezone.utc)
    start_ms = int((now - timedelta(days=90)).timestamp() * 1000)

    conn = await asyncpg.connect(database_url)
    try:
        # One transaction: a failure anywhere restores the previous data and indexes.
        async with conn.transaction():
            await conn.execute("SET LOCAL synchronous_commit = off")
            await conn.execute("SET LOCAL maintenance_work_mem = '512MB'")
            await conn.execute("TRUNCATE TABLE posts, follows, users")

            for statement in DROP_INDEXES:
                await conn.execute(statement)

            # --- generate the graph in memory: users, edges, follower counts ----
            regular = build_users(users, start_ms + 1)
            celebrity_id = ulid_at(start_ms, 0)
            regular_ids = [row[0] for row in regular]

            # The first users follow the celebrity, then Zipf edges are drawn.
            fans = regular_ids[:CELEBRITY_FOLLOWERS]
            follow_rows = [(follower_id, celebrity_id) for follower_id in fans]
            follower_counts = [0] * len(regular_ids)

            remaining = max(edges - len(follow_rows), 0)
            per_user, extra = divmod(remaining, len(regular_ids))
            cumulative, total = zipf_cumulative(len(regular_ids))

            ranks = range(len(regular_ids))
            for follower_index, follower_id in enumerate(regular_ids):
                wanted = per_user + (1 if follower_index < extra else 0)
                # random.choices samples through the cumulative weights in C; the two
                # spare draws cover the (rare) self-match and within-follower repeats.
                chosen: set[int] = set()
                for rank in random.choices(ranks, cum_weights=cumulative, k=wanted + 2):
                    if rank != follower_index:
                        chosen.add(rank)
                        if len(chosen) == wanted:
                            break
                while len(chosen) < wanted:
                    rank = bisect.bisect_right(cumulative, random.random() * total)
                    if rank != follower_index:
                        chosen.add(rank)
                for rank in chosen:
                    follow_rows.append((follower_id, regular_ids[rank]))
                    follower_counts[rank] += 1
            t_generated = time.perf_counter()
            print(f"generated   {len(follow_rows):>9,} edges in {t_generated - started:5.2f}s")

            # --- users: one celebrity + the regular accounts, counters included --
            user_rows = [(celebrity_id, "celebrity", "Celebrity", len(fans))]
            user_rows.extend(
                (user_id, handle, display_name, follower_counts[index])
                for index, (user_id, handle, display_name) in enumerate(regular)
            )
            await _copy(
                conn,
                "users",
                ["id", "handle", "display_name", "follower_count"],
                user_rows,
            )
            t_users = time.perf_counter()
            print(f"users       {len(user_rows):>9,} in {t_users - t_generated:5.2f}s")

            # --- follows: one COPY for the whole graph ---------------------------
            await _copy(conn, "follows", ["follower_id", "followee_id"], follow_rows)
            t_edges = time.perf_counter()
            print(f"follows     {len(follow_rows):>9,} in {t_edges - t_users:5.2f}s")

            # --- posts: one per user, timestamps ascending with the ULID order --
            post_start_ms = int((now - timedelta(hours=24)).timestamp() * 1000)
            posts = [
                (ulid_at(post_start_ms + index, index), author_id, f"post {index} from {author_id}")
                for index, author_id in enumerate(regular_ids)
            ]
            posts.extend(
                (
                    ulid_at(post_start_ms + len(posts) + n, len(posts) + n),
                    celebrity_id,
                    f"celebrity announcement {n + 1}",
                )
                for n in range(CELEBRITY_POSTS)
            )
            created = [now - timedelta(seconds=len(posts) - index) for index in range(len(posts))]
            await _copy(
                conn,
                "posts",
                ["id", "author_id", "body", "created_at"],
                [(pid, aid, body, ts) for (pid, aid, body), ts in zip(posts, created)],
            )
            t_posts = time.perf_counter()
            print(f"posts       {len(posts):>9,} in {t_posts - t_edges:5.2f}s")

            for statement in CREATE_INDEXES:
                await conn.execute(statement)
            t_indexes = time.perf_counter()
            print(f"indexes     rebuilt in {t_indexes - t_posts:5.2f}s")

            # --- every counter must agree with the edges that were loaded --------
            summary = await conn.fetchrow(
                """
                SELECT (SELECT COUNT(*) FROM users)   AS users,
                       (SELECT COUNT(*) FROM follows) AS follows,
                       (SELECT COUNT(*) FROM posts)   AS posts,
                       (SELECT follower_count FROM users WHERE handle = 'celebrity') AS celebrity_followers,
                       (SELECT MAX(follower_count) FROM users) AS max_followers,
                       (SELECT COUNT(*) FROM users u
                         LEFT JOIN (SELECT followee_id, COUNT(*)::int AS total
                                      FROM follows GROUP BY followee_id) AS counts
                                ON counts.followee_id = u.id
                         WHERE u.follower_count <> COALESCE(counts.total, 0)) AS drift
                """
            )
            t_check = time.perf_counter()
            print(f"verified    counters in {t_check - t_indexes:5.2f}s")

            if summary["drift"]:
                raise RuntimeError(
                    f"{summary['drift']} users have follower_count out of sync with follows"
                )
    finally:
        await conn.close()

    elapsed = time.perf_counter() - started
    print(
        "seeded "
        f"{summary['users']:,} users, {summary['follows']:,} follows, "
        f"{summary['posts']:,} posts; celebrity has {summary['celebrity_followers']:,} followers "
        f"(max follower_count {summary['max_followers']:,}, drift {summary['drift']}) "
        f"in {elapsed:.2f}s"
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="Bulk-seed PulseFeed")
    parser.add_argument("--database-url", default=None, help="override DATABASE_URL")
    parser.add_argument("--users", type=int, default=DEFAULT_USERS, help="regular users to create")
    parser.add_argument("--edges", type=int, default=DEFAULT_EDGES, help="total follow edges")
    args = parser.parse_args()

    url = args.database_url or get_settings().database_url
    asyncio.run(seed(url, args.users, args.edges))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
