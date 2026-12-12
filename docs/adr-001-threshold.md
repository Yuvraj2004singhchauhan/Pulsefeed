# ADR 001 — Fanout cutover threshold

- **Status:** Accepted (Phase 04)
- **Date:** 2026-12-12
- **Deciders:** PulseFeed engineering

## Context

PulseFeed has two ways to deliver a post to followers:

1. **Fanout-on-write** — the worker pushes the post id into every follower's
   Redis sorted set (`timeline:<follower>`). Reads are cheap and do not touch the
   follow graph, but the write cost grows linearly with follower count.
2. **Fanout-on-read** — the worker only writes `author_posts:<author>` and each
   reader merges the author's newest posts into their timeline. Writes are O(1),
   reads pay a small, bounded merge cost.

The Phase 03 worker fanned every post out on write. The seeded dataset has a
single celebrity account with **100,000 followers**, which is enough to expose
the failure mode.

## Measurement

Host: 2-vCPU Docker Desktop (Postgres 16.16, Redis 7.4.12, Python 3.12), the
same dataset used for the Phase 02/03 benchmarks. `loadtest/viral.js` publishes
one celebrity post while 100 VUs paginate follower feeds for 30 s, and polls the
**last follower in the worker's paging order** until the post appears. That
end-to-end delay is the fanout stall.

| Metric | Before (fanout-on-write) | After (hybrid, warm) |
| --- | --- | --- |
| Follower timelines written | 100,000 | **0** |
| Worker fanout, isolated warm (`fanout_post`) | 5,669 ms | **2.7–3.7 ms** |
| Fanout stall, end-to-end (k6) | **5,895 ms** | **213 ms** |
| k6 requests (30 s, 100 VUs) | 9,916 | 8,700 |
| k6 throughput | 328.7 req/s | 286.8 req/s |
| k6 p50 / p99 | 294.3 / 612.6 ms | 341.1 / 477.1 ms |
| Failed requests | 0% | 0% |
| Posts not visible before timeout | 0 | 0 |

The before run used the Phase 03 behaviour (threshold temporarily disabled for
both API and worker). The after run uses the shipped `FANOUT_THRESHOLD = 10,000`.
Under the same 100-VU read load the worker's measured fanout ranged 7.2–13.1 ms
because k6, uvicorn and the worker compete for 2 vCPUs; the isolated warm cost is
2.7–3.7 ms. Both are three orders of magnitude below the 5.7 s write fanout.

## Decision

Set `FANOUT_THRESHOLD = 10,000` followers in `app/shared/config.py`.

- Authors with `follower_count < 10,000` are pre-pushed to follower timelines.
- Authors at or above the threshold are stored only in `author_posts:<id>`; the
  fanout worker performs **zero follower writes** for their posts.
- `GET /feed` merges the viewer's pre-pushed ids with the newest ids of every
  celebrity they follow using `heapq.merge` (descending ULID order), deduplicates,
  slices to the page size, and hydrates in one `WHERE id = ANY($1)` query.

The 100,000-follower measurement proves the bottleneck exists and that the
hybrid path removes it. 10,000 is the operating cutoff chosen for this system
(the spec target); it leaves generous headroom over ordinary accounts in the
seeded power-law graph while keeping the read-time merge set small.

## Consequences

- A celebrity post costs one `ZADD` plus one `SELECT follower_count` instead of
  up to 100,000 timeline writes, so a viral event cannot stall the consumer.
- Feed reads now issue two Postgres queries (celebrity followees + batch
  hydration) instead of one, and merge in Python. The extra query is indexed by
  the `(follower_id, followee_id)` primary key.
- Soft-deleted posts are filtered during hydration, so neither path needs a
  cleanup sweep. A pre-Phase-04 timeline that still contains a celebrity post is
  deduplicated by the merge.
- Backfill applies the same rule (`scripts/backfill_timelines.py`), so rebuilt
  timelines match worker-produced ones.
- Threshold changes take effect on process restart; the setting is shared by the
  API and worker through `Settings`.
