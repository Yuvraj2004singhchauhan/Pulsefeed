"""Fanout-on-write worker: Redis Streams in, pipelined timeline writes out.

The API publishes one ``post.created`` entry per post. This process reads the
stream through a consumer group, stores the post under ``author_posts:<id>`` and
pre-pushes it to every follower's ``timeline:<id>`` sorted set, then acknowledges
the entry. A post is only ever read back from the timeline, so ``GET /feed``
never touches the follow graph.

Hybrid cutover (Phase 04): an author at or above ``fanout_threshold`` followers
is a celebrity. Their posts are written only to ``author_posts:<id>`` and are
merged into follower feeds at read time, so a viral post costs zero follower
writes instead of 100,000 of them.

Crash safety: a message is acknowledged only after all of its timeline writes
have been flushed. If a worker dies mid-batch, another worker reclaims the entry
with ``XAUTOCLAIM`` once it has been idle for ``fanout_claim_idle_ms`` and
replays it. Replays are idempotent: ``ZADD`` of the same post id and score is a
no-op and the rank trim only drops the oldest entries.
"""

from __future__ import annotations

import asyncio
import os
import signal
import socket
import time
from typing import Any

import asyncpg
import redis.asyncio as redis
from redis.exceptions import ResponseError

from app.shared.config import get_settings
from app.shared.db import close_pool, get_pool, init_pool
from app.shared.kv import close_kv, get_kv, init_kv
from app.shared.logger import configure_logging, get_logger
from app.shared.ulid_gen import ulid_timestamp_ms

logger = get_logger(__name__)


def author_key(author_id: str) -> str:
    return f"author_posts:{author_id}"


def timeline_key(user_id: str) -> str:
    return f"timeline:{user_id}"


async def ensure_group(
    kv: redis.Redis, stream: str | None = None, group: str | None = None
) -> None:
    """Create the consumer group (and stream) if it does not exist yet."""
    settings = get_settings()
    try:
        await kv.xgroup_create(
            stream or settings.post_stream, group or settings.fanout_group, id="0", mkstream=True
        )
    except ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise


async def fanout_post(
    db: asyncpg.Pool | asyncpg.Connection,
    kv: redis.Redis,
    post_id: str,
    author_id: str,
    max_length: int | None = None,
) -> int:
    """Write one post to the author's own key and every follower timeline.

    Ordinary authors are fanned out on write: followers are paged in
    ``follow_page_size`` batches ordered by ``follower_id`` and each batch is one
    pipeline of ``ZADD`` + ``ZREMRANGEBYRANK`` per follower, trimming every
    timeline to the newest ``max_length`` posts.

    A celebrity (``follower_count >= fanout_threshold``) is fanned out on read:
    only ``author_posts:<author_id>`` is written, so this costs 0 follower
    writes and ``GET /feed`` merges the post into follower timelines.

    Returns the number of follower timelines written.
    """
    settings = get_settings()
    limit = max_length or settings.timeline_max_length
    score = ulid_timestamp_ms(post_id)

    await kv.zadd(author_key(author_id), {post_id: score})

    follower_count = await db.fetchval(
        "SELECT follower_count FROM users WHERE id = $1", author_id
    )
    if follower_count is not None and follower_count >= settings.fanout_threshold:
        return 0

    last_follower = ""
    written = 0
    while True:
        rows = await db.fetch(
            """
            SELECT follower_id
              FROM follows
             WHERE followee_id = $1
               AND follower_id > $2
             ORDER BY follower_id
             LIMIT $3
            """,
            author_id,
            last_follower,
            settings.follow_page_size,
        )
        if not rows:
            return written

        pipe = kv.pipeline(transaction=False)
        for row in rows:
            key = timeline_key(row["follower_id"])
            pipe.zadd(key, {post_id: score})
            # Keep the newest `limit` entries: drop ranks 0 .. -(limit + 1).
            pipe.zremrangebyrank(key, 0, -(limit + 1))
        await pipe.execute()

        written += len(rows)
        last_follower = rows[-1]["follower_id"]


async def process_entry(
    db: asyncpg.Pool | asyncpg.Connection,
    kv: redis.Redis,
    entry_id: str,
    fields: dict[str, Any] | None,
) -> int:
    """Fan out one stream entry. Raises on malformed or failed entries."""
    fields = fields or {}
    post_id = fields.get("post_id")
    author_id = fields.get("author_id")
    if not post_id or not author_id:
        raise ValueError(f"stream entry {entry_id} is missing post_id/author_id: {fields!r}")

    started = time.perf_counter()
    written = await fanout_post(db, kv, str(post_id), str(author_id))
    logger.info(
        "fanned out post",
        extra={
            "stream_id": entry_id,
            "post_id": str(post_id),
            "author_id": str(author_id),
            "timelines": written,
            "duration_ms": round((time.perf_counter() - started) * 1000, 3),
        },
    )
    return written


async def _handle(
    db: asyncpg.Pool | asyncpg.Connection,
    kv: redis.Redis,
    entry_id: str,
    fields: dict[str, Any] | None,
) -> None:
    """Process then acknowledge; a failure leaves the entry pending for retry."""
    await process_entry(db, kv, entry_id, fields)
    await kv.xack(get_settings().post_stream, get_settings().fanout_group, entry_id)


async def claim_stale(
    db: asyncpg.Pool | asyncpg.Connection,
    kv: redis.Redis,
    consumer: str,
    min_idle_ms: int = 0,
) -> int:
    """Reclaim and replay pending entries left behind by dead consumers."""
    settings = get_settings()
    claimed = 0
    start = "0-0"
    while True:
        result = await kv.xautoclaim(
            settings.post_stream,
            settings.fanout_group,
            consumer,
            min_idle_time=min_idle_ms,
            start_id=start,
            count=settings.fanout_read_batch,
        )
        next_start, entries = result[0], result[1]
        for entry_id, fields in entries:
            await _handle(db, kv, entry_id, fields)
            claimed += 1
        if not entries:
            return claimed
        if next_start in ("0-0", b"0-0") or next_start == start:
            return claimed
        start = next_start


async def drain_once(
    db: asyncpg.Pool | asyncpg.Connection,
    kv: redis.Redis,
    consumer: str = "drain",
) -> int:
    """Read every unread entry once (non-blocking). Primarily used by tests."""
    settings = get_settings()
    await ensure_group(kv)
    processed = 0
    while True:
        response = await kv.xreadgroup(
            settings.fanout_group,
            consumer,
            {settings.post_stream: ">"},
            count=settings.fanout_read_batch,
        )
        if not response:
            return processed
        for _, entries in response:
            for entry_id, fields in entries:
                await _handle(db, kv, entry_id, fields)
                processed += 1


async def consume(
    db: asyncpg.Pool | asyncpg.Connection,
    kv: redis.Redis,
    consumer: str,
    stop: asyncio.Event | None = None,
) -> None:
    """Claim stale entries, then block on new ones until ``stop`` is set."""
    settings = get_settings()
    await ensure_group(kv)
    logger.info(
        "fanout worker started",
        extra={
            "consumer": consumer,
            "stream": settings.post_stream,
            "group": settings.fanout_group,
            "claim_idle_ms": settings.fanout_claim_idle_ms,
        },
    )

    while stop is None or not stop.is_set():
        claimed = await claim_stale(db, kv, consumer, settings.fanout_claim_idle_ms)
        if claimed:
            logger.info("reclaimed pending entries", extra={"count": claimed})

        response = await kv.xreadgroup(
            settings.fanout_group,
            consumer,
            {settings.post_stream: ">"},
            count=settings.fanout_read_batch,
            block=settings.fanout_read_block_ms,
        )
        for _, entries in response or []:
            for entry_id, fields in entries:
                await _handle(db, kv, entry_id, fields)


def consumer_name() -> str:
    settings = get_settings()
    if settings.fanout_consumer:
        return settings.fanout_consumer
    return f"{socket.gethostname()}-{os.getpid()}"


async def main() -> None:
    configure_logging()
    await init_pool()
    kv = init_kv()
    stop = asyncio.Event()
    try:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, stop.set)
            except NotImplementedError:  # Windows proactor loop
                pass
        await consume(get_pool(), kv, consumer_name(), stop)
    finally:
        await close_pool()
        await close_kv()
        logger.info("fanout worker stopped")
