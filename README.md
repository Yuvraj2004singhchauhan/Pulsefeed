# PulseFeed

A distributed hybrid social feed engine in Python that empirically measures the follower
threshold where **fanout-on-write** (pre-pushing posts into follower timelines) stops being
viable and the system must shift to **fanout-on-read** (read-time merging).

Target threshold under study: **10,000 followers**.

## Stack

| Layer | Technology |
| --- | --- |
| Runtime | Python 3.12+, `uv`, `pytest` + `pytest-asyncio` |
| API | FastAPI + Uvicorn |
| Fanout worker | Async Redis Streams consumer (`XREADGROUP`) |
| Primary store | PostgreSQL 16 via `asyncpg` (raw SQL, `COPY` bulk loads) |
| Cache / timelines / broker | Redis 7 via `redis.asyncio` (ZSETs, Streams, pipelines, Lua) |
| IDs | `python-ulid` (time-sortable) |
| Load testing | `k6` |

## Architecture (target)

```text
             ┌──────────────┐   POST /posts    ┌─────────────────────┐
  clients ──▶│  api_server  │─────────────────▶│  Redis Streams      │
             │  (FastAPI)   │   XADD           │  feed:fanout        │
             └──────┬───────┘                  └──────────┬──────────┘
                    │ read feed                           │ XREADGROUP
                    ▼                                     ▼
             ┌──────────────┐                  ┌─────────────────────┐
             │ Redis ZSETs  │◀──── ZADD ───────│  fanout_worker      │
             │ timeline:*   │                  │  (pipelined writer) │
             └──────┬───────┘                  └──────────┬──────────┘
                    │                                     │ follow graph
                    └──────────────┬──────────────────────┘
                                   ▼
                          ┌─────────────────┐
                          │  PostgreSQL 16  │
                          │ users / follows │
                          └─────────────────┘
```

Fanout-on-write for ordinary authors, fanout-on-read (merge celebrity posts at read time)
once `follower_count` crosses the measured cutoff.

## Layout

```text
app/            api_server/, fanout_worker/, shared/ (config, db, kv, ulid_gen, logger)
migrations/     001_init.sql
scripts/        migrate.py, seed.py, export_viewers.py
tests/          pytest integration suite (own pulsefeed_test database)
loadtest/       k6 scenarios
docs/           architecture decision records
```

## Local development

```bash
make up        # Postgres 16 + Redis 7, waits for both healthchecks
make migrate   # applies migrations/*.sql
make seed      # bulk-load 100k users, 1M follows, their posts
make run-api   # uvicorn on http://localhost:8000 (reload)
make viral     # k6 celebrity post + concurrent feed reads
make test      # pytest
make down
```

Configuration comes from environment variables or `.env` (see `app/shared/config.py`):
`DATABASE_URL`, `REDIS_URL`, `LOG_LEVEL`, `JWT_SECRET`, `JWT_TTL_SECONDS`,
`FANOUT_THRESHOLD` (default `10000`), and the Phase 06 limits
`RATE_LIMIT_ENABLED`, `RATE_LIMIT_CAPACITY`, `RATE_LIMIT_REFILL_PER_SECOND`,
`RATE_LIMIT_BYPASS_TOKEN`. The local `.env` pins:

```dotenv
DATABASE_URL=postgresql://postgres:postgres@localhost:5433/pulsefeed
REDIS_URL=redis://localhost:6379/0
```

> Postgres is published on host port **5433** because a native PostgreSQL service owns
> 5432 on this machine. Inside the container it still listens on 5432; credentials are
> `postgres` / `postgres`, database `pulsefeed`.

> On Git Bash there is no GNU `make`, only `mingw32-make`. `~/.bashrc` defines
> `alias make=mingw32-make`; open a new shell (or run `mingw32-make <target>`) to use it.

## Phase status

### Phase 00 — Foundations & Infrastructure ✅

Implemented:

- `pyproject.toml` (uv): fastapi, uvicorn[standard], asyncpg, redis, python-ulid,
  pydantic-settings, pyjwt, argon2-cffi; dev group: pytest, pytest-asyncio, httpx.
- `docker-compose.yml`: `postgres:16-alpine` (published on host 5433) and `redis:7-alpine`
  (6379), both with healthchecks; `make up` blocks on `docker compose up -d --wait`.
- `migrations/001_init.sql`: `users`, `follows` (+ `idx_follows_by_followee`), `posts`.
- `app/shared/`: `config.py` (pydantic-settings), `db.py` (asyncpg pool), `kv.py` (redis
  pool), `ulid_gen.py`, `logger.py` (JSON formatter).
- `scripts/migrate.py`: applies each `migrations/*.sql` once, tracked in
  `schema_migrations`.
- `Makefile`: `up`, `down`, `logs`, `ps`, `migrate`, `psql`, `test`.

Verification (`make up && make migrate`, with `DATABASE_URL` coming from `.env` only):

```text
$ make up
 ✔ Container pulsefeed-postgres    Healthy
 ✔ Container pulsefeed-redis       Healthy

$ make migrate
applied 001_init.sql
migrations complete (1 applied)

# second run is a no-op
$ make migrate
 database already up to date
```

Tables verified via `\dt` / `\d follows`: `users`, `follows`, `posts`, `schema_migrations`,
with `follows_pkey (follower_id, followee_id)` and `idx_follows_by_followee
(followee_id, follower_id)`. `app.shared.db.ping()` returned True against PostgreSQL 16.16
and `app.shared.kv.ping()` returned True against Redis 7.4.12.

### Phase 01 — Core Domain & Bulk Seeder ✅

Endpoints (`app/api_server/`, mounted in `create_app()`):

| Endpoint | Behaviour |
| --- | --- |
| `POST /users` | Creates a user with a ULID id; `409` on a duplicate handle |
| `POST /users/{id}/follow` | Body `{"follower_id": ...}`; `ON CONFLICT DO NOTHING`, so a replay is a no-op |
| `DELETE /users/{id}/follow` | Mirror image; a replay is a no-op and the counter is clamped at 0 |
| `POST /posts` | Inserts a post with a ULID id; `404` when the author is unknown |
| `DELETE /posts/{id}` | Soft delete (`deleted_at = NOW()`); repeating it still returns `204` |

The follow counter is never updated by a second statement. Each call is a single
statement whose `UPDATE` is driven by the rows the `INSERT ... ON CONFLICT DO
NOTHING` / `DELETE` actually produced:

```sql
WITH ins AS (
    INSERT INTO follows (follower_id, followee_id) VALUES ($1, $2)
    ON CONFLICT (follower_id, followee_id) DO NOTHING RETURNING 1
), upd AS (
    UPDATE users SET follower_count = COALESCE(follower_count, 0) + (SELECT COUNT(*) FROM ins)
     WHERE id = $2 RETURNING follower_count
)
SELECT (SELECT COUNT(*) FROM ins)::int AS inserted, (SELECT follower_count FROM upd);
```

The `UPDATE` also takes a row lock on the followee, so concurrent followers are
serialised onto the correct final count instead of losing increments.

`scripts/seed.py` bulk-loads with `asyncpg.copy_records_to_table`: 100,000 regular
users plus one celebrity account, exactly 100,000 celebrity followers, 1,000,000
total follow edges (Zipf, s = 1.2, distinct within each follower), and 100,020
posts. Every index and constraint is dropped for the load and rebuilt afterwards
inside a single transaction (one sorted index build beats a million incremental
inserts, and a failure rolls back to the previous data). `follower_count` is
counted while the edges are generated and shipped with the `users` COPY, then
cross-checked against `follows` in one hash join — the load raises if any row
drifted.

Verification — `make seed` on a 2 vCPU Docker Desktop host:

```text
$ make seed
generated   1,000,000 edges in  1.52s
users         100,001 in  0.54s
follows     1,000,000 in  2.41s
posts         100,020 in  0.95s
indexes     rebuilt in  6.12s
verified    counters in  0.40s
seeded 100,001 users, 1,000,000 follows, 100,020 posts; celebrity has 100,000 followers (max follower_count 100,000, drift 0) in 12.00s
```

Post-load checks agree with the generator: 100,001 users, 1,000,000 follows,
100,020 posts, 13 accounts at or above the 10,000-follower cutoff for Phase 04,
and **0 rows where `users.follower_count` disagrees with the edge count**. Runs on
this 2 vCPU Docker Desktop host land between 12.0 s and 13.0 s of load time
(~13–14 s wall clock); maintaining the indexes during the load instead took ~21 s.
The remaining time is I/O-bound index building — parallel workers, concurrent
builds and larger `maintenance_work_mem` were all measured and gave no further
reduction.

Verification — `make test` (13 integration tests in `tests/`, against a separate
`pulsefeed_test` database so seeded data is never truncated):

```text
$ make test
.............                                                            [100%]
13 passed in 3.16s
```

The tests cover: ULID ids and duplicate-handle `409`s; a replayed follow keeping
`follows` at one row and `follower_count` at 1; three followers followed by one
unfollow landing on 2; a double unfollow never going negative; 20 concurrent
follows producing exactly 20; `404` for unknown users/posts and `400` for
self-follows; soft delete preserving the row with `deleted_at` set, still `204`
when repeated; and body-length validation (`422`).

Live check through `make run-api` (`uvicorn`, auto-reload) on the seeded database:

```text
# two fresh users, Alice follows Bob twice, then unfollows twice
POST /users/{bob}/follow  -> {"following": true,  "follower_count": 1}
POST /users/{bob}/follow  -> {"following": false, "follower_count": 1}   # replay: no double count
DELETE /users/{bob}/follow -> {"following": false, "follower_count": 0}
DELETE /users/{bob}/follow -> {"following": false, "follower_count": 0}  # never -1

DELETE /posts/{id} -> 204, and the row survives:
 id                        | deleted_at
 01M9AXJT2CBWRWH9QWZ376JT5Z | 2026-12-08 13:30:41.567644+00
```

Following the seeded celebrity twice returned `follower_count` 100001 then
100001 again, and `/openapi.json` exposed `/users`, `/users/{user_id}/follow`,
`/posts`, `/posts/{post_id}`. The verification users were removed afterwards so
the dataset is back to the exact seeded counts.

### Phase 02 — Naive Pull Feed & Baseline Benchmark ✅

`GET /feed?viewer_id=...&limit=20&cursor=...` reads the follow graph directly with
one SQL statement in `app/api_server/feed.py`:

```sql
  FROM follows f
  JOIN posts p ON p.author_id = f.followee_id
  JOIN users u ON u.id = p.author_id
 WHERE f.follower_id = $1
   AND p.deleted_at IS NULL
   AND ($2::text IS NULL OR p.id < $2)
 ORDER BY p.id DESC
 LIMIT $3
```

Pagination is keyset-only — `posts.id` is a time-sortable ULID primary key, so
`id < cursor` plus the backward index scan both filters and orders without an
`OFFSET`. `next_cursor` is returned only when a full page was read. Soft-deleted
posts never appear, and an unknown viewer gets an empty feed rather than a 404.

Every response (including `404`/`422`) carries `X-Response-Time-Ms` and
`X-DB-Queries`. The count comes from an asyncpg query logger that increments a
per-request counter; the driver's own connection-recycling script is filtered out,
so `/feed` reports exactly `1`, and Phase 03 can prove its batch hydration count.

Load test: `scripts/export_viewers.py` (`make viewers`) samples 200 seeded users
with at least ten followees into `loadtest/viewers.json`. `loadtest/baseline.js`
runs 100 constant VUs for 30 s, each reading up to three pages (`limit=20`) of its
viewer's feed. `summaryTrendStats` enables p50/p99, and `handleSummary` prints a
compact JSON result.

Verification — `make loadtest` against the seeded dataset on the same 2 vCPU
Docker Desktop host, with Postgres 16.16 and Redis 7.4.12 running locally:

```text
$ make viewers
wrote 200 viewer ids to loadtest\viewers.json

$ make loadtest
{
  "scenario": "phase-02 naive pull feed",
  "vus": 100,
  "duration": "30s",
  "requests": 18990,
  "req_per_sec": 629.9,
  "failed_rate": 0,
  "p50_ms": 140.5397,
  "p90_ms": 181.35251000000002,
  "p99_ms": 572.0151310000009,
  "max_ms": 5560.1265
}
```

| Phase 02 baseline (naive JOIN) | Value |
| --- | --- |
| Load | 100 VUs × 30 s, 3 pages/iteration |
| Requests | 18,990 (629.9 req/s) |
| Failed requests | 0% |
| p50 latency | **140.5 ms** |
| p90 latency | 181.4 ms |
| p99 latency | **572.0 ms** |
| Max latency | 5,560.1 ms |

This is the number Phase 03 set out to beat. The tail is the JOIN doing per-page
work against 1M follow edges; Redis timeline reads plus one batch hydration
replace it — see the Phase 03 measurement for what actually happened on this host.

Verification — `make test` (23 tests; the new `tests/test_feed.py` covers
follow-graph filtering, newest-first ordering, keyset pagination with no gaps or
duplicates, soft-delete exclusion, limit validation, and the timing/query headers):

```text
$ make test
.......................                                                  [100%]
23 passed in 4.51s
```

Live pagination check against the running API confirmed `next_cursor` walking the
second page without repeating the first, and the access log stayed error-free.

### Phase 03 — Event Stream & Fanout-on-Write Worker ✅ (benchmark caveat below)

`POST /posts` now publishes `post_id` + `author_id` to the Redis stream
`stream:post_created`. The new `app/fanout_worker` process runs a consumer group
(`fanout`, `XREADGROUP ... BLOCK 1000`) and, for every entry:

1. `ZADD author_posts:<author_id> <ulid_ts> <post_id>`,
2. pages the followers in batches of 1,000 ordered by `follower_id`,
3. pipelines `ZADD timeline:<follower_id>` + `ZREMRANGEBYRANK` (trim to 500),
4. `XACK`s the entry only after every batch has been flushed.

A worker that dies mid-fanout leaves the entry pending; another worker claims it
with `XAUTOCLAIM` once it has been idle for `fanout_claim_idle_ms` (30 s) and
replays it. Replays are idempotent — the sorted-set member is the post id, so a
second `ZADD` cannot duplicate a timeline entry.

`GET /feed` no longer reads `follows`. It loads the newest `limit + 1` ids from
`timeline:<viewer_id>` (page boundary = score/ULID position, no offset) and
hydrates them with one `WHERE id = ANY($1::text[])` query. Responses carry
`X-Feed-Source: redis` (the Phase 07 fallback will set `postgres-fallback`) and
still report `X-DB-Queries: 1`.

New commands: `make run-worker` (the worker) and `make backfill`
(`scripts/backfill_timelines.py`), which rebuilds timelines for rows that predate
the worker. The backfill reads the follow graph once, ordered by `followee_id`,
and issues one grouped `ZADD` plus one trim per follower per author batch.

Verification — 31 tests (`make test`; new `tests/test_fanout.py` covers event
publication, follower batching past 1,000, trim to the configured length,
idempotent replay, XAUTOCLAIM recovery, and malformed entries):

```text
$ make test
...............................                                          [100%]
31 passed in 7.81s
```

Verification — backfill of the seeded 100k-user dataset:

```text
$ make backfill
reset         100,000 keys matching timeline:*
reset           1,000 keys matching author_posts:*
authors       100,001 author_posts keys from 100,020 posts
follows     1,000,000 edges -> 1,000,000 timeline writes in  54.5s
backfilled  100,020 posts, 1,000,000 edges -> 1,000,000 timeline writes (trim 500) in 54.5s
```

Verification — crash/restart. The worker was killed mid-run, a celebrity post
was created while it was down, a second consumer read the entry and died before
acking it (pending, owned by `ghost`), and the worker was restarted:

```text
$ redis-cli XPENDING stream:post_created fanout     # worker down, ghost died
1
$ redis-cli ZSCORE timeline:<follower> <post_id>    # not fanned out yet
(nil)
$ uv run python -m app.fanout_worker
{"message": "fanned out post", "stream_id": "1796912589535-0", "timelines": 100000, ...}
{"message": "reclaimed pending entries", "count": 1, ...}

$ redis-cli XPENDING stream:post_created fanout
0
$ <SCAN every timeline:* and ZSCORE the post id>
100000
```

Zero lost and zero duplicate entries: the post is in exactly 100,000 follower
timelines (the celebrity's follower count) after the reclaim, and the feed for a
follower immediately shows it at the top.

#### Benchmark: Phase 02 vs Phase 03

Both rows were re-measured on the same host, the same 2-vCPU Docker Desktop
environment, `127.0.0.1` (a `localhost` URL adds ~200 ms of name-resolution
latency on this machine), 100 VUs × 30 s, 3 pages per iteration. The Phase 02 row
comes from a throwaway server exposing the exact Phase 02 SQL with the same
middleware, run back-to-back with Phase 03.

| Metric | Phase 02 naive JOIN | Phase 03 Redis timeline |
| --- | --- | --- |
| Requests | 16,344 | 12,628 |
| Throughput | 542 req/s | 418 req/s |
| Failed | 0% | 0% |
| p50 (client) | **162.5 ms** | 230.0 ms |
| p90 (client) | 263.4 ms | 276.0 ms |
| p99 (client) | 534.1 ms | **446.1 ms** |
| Server p50 (`X-Response-Time-Ms`) | 139.6 ms | 200.6 ms |
| Server p99 | 445.4 ms | 370.4 ms |

`baseline.js` now also records the server-side `X-Response-Time-Ms` as
`server_latency`, because client latency on this host is dominated by CPU
contention between k6 and the single-process uvicorn worker.

What the numbers actually say:

- p99 improves ~16% (534 → 446 ms) and the tail is more stable, but **p50 is
  worse and throughput drops**. The spec expected a sharp p99 drop; that did not
  happen here.
- The reason is dataset shape, not the join plan. Seeded viewers follow ~10
  accounts that have one post each, so the Phase 02 keyset JOIN touches ~10 index
  entries and returns in well under a millisecond. Single-VU server time is
  4.1 ms (Phase 02) vs 5.3 ms (Phase 03): the difference is essentially the added
  Docker-networked Redis round trip, not SQL work.
- Phase 03 still delivers its structural goals: `GET /feed` never reads the
  follow graph, a page costs exactly one Postgres query regardless of how many
  authors appear, and fanout is crash-safe.

The win this phase was designed for would need a heavier read path — viewers
following many high-volume accounts, or Postgres under concurrent write load.
That is what Phase 04's celebrity case will separately measure.

### Phase 04 — Hybrid Cutover (Solving the Celebrity Bottleneck) ✅

`FANOUT_THRESHOLD` (default **10,000** followers) is now shared by the API and
the worker through `app/shared/config.py`. Authors at or above the cutoff are
celebrities:

- `app/fanout_worker/worker.py` writes only `author_posts:<author_id>` for a
  celebrity post and returns without touching any follower timeline, so the
  fanout costs **0 follower writes**. Ordinary authors are still paged and
  pre-pushed exactly as in Phase 03.
- `GET /feed` performs hybrid read-time merging in `app/api_server/feed.py`: it
  reads the viewer's pre-pushed ids, looks up the celebrity accounts the viewer
  follows, pipelines one `ZREVRANGE`/`ZREVRANGEBYSCORE` per `author_posts` key,
  then merges every descending id list with `heapq.merge(other, reverse=True)`.
  The merged list is deduplicated, sliced to `limit + 1` for pagination, and
  hydrated with the same single `WHERE id = ANY($1::text[])` query.
- A pre-Phase-04 timeline that still contains a celebrity post is handled by the
  deduplication step, and soft-deleted posts remain filtered during hydration.
- `scripts/backfill_timelines.py` applies the same rule, so rebuilt timelines
  match what the worker would produce.

Feed responses still carry `X-Feed-Source: redis`. `X-DB-Queries` is now `2`
for a feed page: one indexed lookup of the viewer's celebrity followees plus one
batch hydration query. Soft-deleted/unknown ids are still dropped.

New load test: `loadtest/viral.js` (`make viral`) publishes a post from the
seeded celebrity while 100 VUs paginate follower feeds, and polls the **last
follower in the worker's ascending paging order** until the post appears. That
end-to-end delay is the fanout stall. `scripts/export_viewers.py` now also emits
`loadtest/celebrity.json` (celebrity id, a 100-follower sample, and that last
follower).

Verification — `make test` (35 tests; new coverage for zero-follower-write
celebrity fanout, hybrid merge ordering, and legacy-push deduplication):

```text
$ make test
...................................                                      [100%]
35 passed in 8.17s
```

Verification — hybrid backfill of the seeded dataset:

```text
$ make backfill
reset         100,000 keys matching timeline:*
reset           1,000 keys matching author_posts:*
authors       100,001 author_posts keys from 100,022 posts
follows     1,000,000 edges ->   537,808 timeline writes in  24.8s
backfilled  100,022 posts, 1,000,000 edges -> 537,808 timeline writes
            (trim 500, 462,192 celebrity edges merged on read) in 24.8s
```

Verification — celebrity fanout is under 5 ms in isolation with zero follower
writes (the first call after process start pays connection setup, 29 ms):

```text
run 2: 0 follower writes, 3.666 ms
run 3: 0 follower writes, 3.228 ms
run 4: 0 follower writes, 3.226 ms
run 5: 0 follower writes, 2.665 ms
...
```

Under the 100-VU k6 load the worker's own `duration_ms` was 7.2–13.1 ms because
k6, uvicorn and the worker share this 2-vCPU host; it still wrote zero follower
timelines. A follower feed immediately returned the new post at the top.

#### Benchmark: celebrity post, before vs after

Both runs use the same seeded dataset and host (2-vCPU Docker Desktop), the same
`loadtest/viral.js` (100 VUs x 30 s, one celebrity post), and poll the same last
follower. **Before** temporarily disables the cutoff in both processes, i.e. the
exact Phase 03 write fanout. **After** is the shipped 10,000 threshold.

| Metric | Before (fanout-on-write) | After (hybrid read merge) |
| --- | --- | --- |
| Follower timelines written | 100,000 | **0** |
| Worker fanout, isolated warm | 5,669 ms | **2.7–3.7 ms** |
| Fanout stall, end-to-end (k6) | **5,895 ms** | **213 ms** |
| Requests | 9,916 | 8,700 |
| Throughput | 328.7 req/s | 286.8 req/s |
| Failed requests | 0% | 0% |
| p50 latency | 294.3 ms | 341.1 ms |
| p99 latency | **612.6 ms** | **477.1 ms** |
| Max latency | 1,329.1 ms | 1,031.6 ms |
| Posts not visible before timeout | 0 | 0 |

The cutover removes the 5.7 s write stall entirely. End-to-end visibility drops
to 213 ms (one poll interval plus a feed round trip under load), the p99 improves
from 612.6 ms to 477.1 ms, and throughput is 13% lower because every feed read now
runs the extra celebrity-followee lookup. The threshold rationale and the full
measurement are recorded in `docs/adr-001-threshold.md`.

### Phase 05 — Post Caching & Singleflight Stampede Protection ✅

Hydrated payloads now live in Redis for five minutes
(`cache_ttl_seconds`, default 300), written and read by
`app/api_server/cache.py`:

- `post:<post_id>` -> `{id, author_id, body, created_at}`
- `user:<user_id>` -> `{id, handle, display_name}`

A feed page reads both sets with two `MGET` round trips; only ids that missed
reach Postgres. `DELETE /posts/{id}` removes the post's cache entry (and the
author card hydrated beside it) in the same handler, so a warm cache cannot keep
serving a deleted body. Soft-deleted posts are never cached.

`app/shared/singleflight.py` implements the coalescing primitive: a
`dict[str, asyncio.Future]` guarded by the event loop. The first caller for a key
runs the loader; every caller that arrives while it is in flight awaits the same
future. Failed or cancelled flights are removed immediately so the next reader
retries instead of inheriting a poisoned entry. Hydration keys are the sorted
set of missing ids, so a burst of readers hitting the same cold page collapses
into exactly one database query.

`X-DB-Queries` therefore tells the caching story directly: a **cold** feed page
costs 3 queries (celebrity followees, posts, authors) and a **warm** page costs
1 (celebrity followees only). The viewer timeline read and the celebrity-followee
lookup are now overlapped with `asyncio.gather`, since they are independent.

Verification — `make test` (41 tests; new coverage for singleflight coalescing,
retry after failure, cache TTL/keys, delete invalidation, and the 200-reader
stampede):

```text
$ make test
.........................................                                [100%]
41 passed in 11.03s
```

The stampede test fires 200 concurrent `GET /feed` requests at a cold post and
counts the hydration statements that reach Postgres:

```text
assert post_queries == 1, "200 concurrent misses must collapse into one query"
# 200 responses, all 200 OK, all containing the post
```

#### Benchmark: Phase 04 vs Phase 05

Same seeded dataset, host, `127.0.0.1`, and `loadtest/baseline.js`
(100 VUs × 30 s, 3 pages, limit 20). **Before** is the committed Phase 04 code.
**After** is the same test with the payload cache warm, immediately following a
cold-cache run.

| Metric | Before (no cache) | After (warm cache) |
| --- | --- | --- |
| Postgres queries, warm page | 2 | **1** |
| Postgres queries, cold page | 2 | 3 |
| Throughput | 286–292 req/s | 249–294 req/s |
| p50 latency | 338–339 ms | 273–350 ms |
| p99 latency | 478–588 ms | 484–1,730 ms |
| Server p50 (`X-Response-Time-Ms`) | 317.1 ms | **231–318 ms** |
| Server p99 | 438–466 ms | 414–1,670 ms |

What the numbers actually say:

- Caching removes both hydration queries from a warm page; the server-side p50
  drops from 317 ms to 231–254 ms in the cleaner runs (roughly 20–27%).
- **Throughput did not increase further.** Runs varied from 249 to 294 req/s,
  overlapping the 286–292 req/s before range. This box is a 2-vCPU Docker
  Desktop host sharing CPU with k6, uvicorn, Docker, and desktop applications;
  repeated back-to-back runs degrade visibly (one 30 s run fell to 202 req/s and
  a 29.8 s client-side maximum). The cache replaces one cheap indexed Postgres
  query with two Redis round trips, so wall-clock wins show up as server
  latency, not as client throughput when the CPU is the bottleneck.
- The spec's expected "throughput increases further" did not hold on this host
  and is recorded as such rather than claiming a win.
- Read correctness is unchanged: all Phase 02–04 feed tests (hybrid merge,
  celebrity visibility, keyset pagination, soft deletes) pass with the cache in
  front of hydration.

### Phase 06 — Auth & Redis Lua Rate Limiting ✅

**Auth** (`app/api_server/auth.py`, helpers in `app/shared/security.py`):

- `POST /auth/register` (`handle`, `display_name`, `password`) hashes the
  password with Argon2id, inserts the user, and returns
  `{access_token, token_type, expires_in, user}`. A duplicate handle is `409`.
- `POST /auth/login` verifies the password and returns the same token shape.
  A wrong password and an unknown handle both answer `401` with the identical
  body `invalid handle or password`.
- Tokens are HS256 JWTs (`pyjwt`) with `sub` = user id, plus `handle`, `iat`,
  `exp`. TTL and secret come from `jwt_ttl_seconds` / `jwt_secret`.
- **Every** hash and verify runs as `await asyncio.to_thread(...)`. Argon2 is
  CPU- and memory-hard and would otherwise stall the event loop for every
  login; `tests/test_auth.py` proves the loop keeps turning.
- An unknown handle still runs one full Argon2 verification against a
  pre-computed dummy hash, so login timing cannot reveal which handles exist.
  Accounts without a stored hash (Phase 01 users) take the same path.
- Backward compatible: `POST /posts` takes `author_id` from the body **or** from
  the token, and `GET /feed` takes `viewer_id` **or** the token. Sending both,
  or only the old explicit id, behaves exactly as before, so the Phase 02–05
  tests and `loadtest/*.js` scripts still pass.

**Rate limiting** (`app/shared/ratelimit.py`): a token bucket in one Redis hash
per identity, refilled and charged inside a single Lua script registered with
`register_script` (first call `EVALSHA`-misses once, then runs by SHA):

```lua
local now = redis.call('TIME')                     -- one clock for all API processes
local stored = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
-- refill: tokens = min(capacity, tokens + elapsed * refill / 1000)
-- charge:  if tokens >= cost then tokens = tokens - cost; allowed = 1
redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', now_ms)
redis.call('PEXPIRE', KEYS[1], ttl)
return {allowed, math.floor(tokens), retry_ms}
```

Redis runs the read-modify-write atomically, so concurrent requests cannot
overspend the bucket. The limiter is a FastAPI dependency on `POST /posts` and
`GET /feed` (`dependencies=[Depends(rate_limit)]`). When the bucket is empty the
request fails with `429 Too Many Requests`, `Retry-After` in whole seconds, and
`X-DB-Queries: 0` — the handler never runs.

Bucket identity is the Bearer user id, else the `viewer_id` query parameter,
else the client IP. That gives each viewer its own bucket in the k6 feed tests.
Defaults are `RATE_LIMIT_CAPACITY=1000` (burst) and
`RATE_LIMIT_REFILL_PER_SECOND=200`. Load tests can bypass the limiter either by
starting the API with `RATE_LIMIT_ENABLED=false`, or by setting
`RATE_LIMIT_BYPASS_TOKEN` and passing `RL_BYPASS=<token>` to k6 (both scripts
send it as `X-RateLimit-Bypass`).

Verification — `uv run pytest -q` (59 tests; new files `tests/test_auth.py` and
`tests/test_ratelimit.py`):

```text
$ uv run pytest -q
...........................................................              [100%]
59 passed in 17.91s
```

The required concurrency test fires 100 parallel `GET /feed` requests against a
20-token bucket (capacity 20, refill 0.001/s so nothing refills mid-burst):

```text
tests/test_ratelimit.py::test_hundred_concurrent_requests_leave_twenty_tokens
assert codes[200] == 20   # exactly 20 allowed
assert codes[429] == 80   # exactly 80 rejected, every one with Retry-After >= 1
```

The event-loop test measures a heartbeat task while 8 logins hash and verify at
the same time, and asserts the longest loop gap stays below half of one Argon2
verification.

Live check through `uvicorn` on the seeded database, started with
`RATE_LIMIT_CAPACITY=20 RATE_LIMIT_REFILL_PER_SECOND=0.001`:

```text
register 201 user 01M9TKAGT8KGW7PSPFCYC1XQBP token chars 220
login 200 wrong password 401 unknown handle 401
feed with token 200 post with token 201 True
25 parallel feed reads -> {200: 20, 429: 5}
retry-after samples ['1000']
```

20 of the 25 requests passed, the other 5 got `429` with a `Retry-After` header
(1000 s, which is what a 0.001 token/s refill implies). The check user and its
post were removed afterwards, so the seeded dataset is unchanged.

### Phase 07 — pending
