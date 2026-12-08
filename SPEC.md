# Project Specification: PulseFeed (8-Phase Hybrid Feed Engine in Python)

## 1. Objective & Agent Execution Rules
Build **PulseFeed**, a distributed hybrid social feed engine in **Python 3.12+** backed by PostgreSQL and Redis.
- **Core Goal:** Empirically measure and prove the exact follower threshold (target: **10,000 followers**) where pre-pushing posts (`Fanout-on-Write`) becomes a latency bottleneck under celebrity accounts and must switch to read-time merging (`Fanout-on-Read`).
- **Agent Rule:** Implement strictly **one phase at a time**. Do not proceed to Phase $N+1$ until every task and verification check in Phase $N$ passes and is recorded in `README.md`.

## 2. Tech Stack & Layout
- **Runtime & Tooling:** Python 3.12+, `uv` (`pyproject.toml`), `pytest` + `pytest-asyncio`
- **API Process (`app/api_server`):** FastAPI + Uvicorn (REST/JSON API, request-scoped batching, rate limiting, circuit breaker)
- **Worker Process (`app/fanout_worker`):** Async Redis Streams consumer (`XREADGROUP`) + pipelined Redis timeline writer
- **Primary Database:** PostgreSQL 16 via `asyncpg` (raw SQL + `COPY` bulk loading)
- **Cache, Timelines & Broker:** Redis 7 via `redis.asyncio` (Sorted Sets `ZADD`, Streams `XADD`/`XREADGROUP`, Pipelines, Lua scripts)
- **ID Generation:** `python-ulid` (lexicographically sortable by timestamp)
- **Load Testing:** `k6` (`loadtest/baseline.js`, `loadtest/viral.js`)

```text
pulsefeed/
├── app/
│   ├── api_server/            # FastAPI routes, feed assembly, singleflight, circuit breaker
│   ├── fanout_worker/         # Redis Streams consumer group + pipelined ZADD fanout
│   └── shared/                # config.py, db.py, kv.py, ulid_gen.py, singleflight.py, logger.py
├── migrations/
│   └── 001_init.sql           # users, follows (covering index), posts (ULID)
├── scripts/
│   └── seed.py                # Fast asyncpg COPY seeder (100k+ users, 100k+ celebrity)
├── loadtest/
│   ├── baseline.js            # k6 normal feed read/write load
│   └── viral.js               # k6 celebrity post spike + concurrent timeline reads
├── docs/
│   └── adr-001-threshold.md   # Architecture Decision Record documenting the measured cutoff
├── docker-compose.yml         # Postgres 16 + Redis 7 with healthchecks
├── Makefile                   # up, down, migrate, seed, run-api, run-worker, loadtest, test
├── pyproject.toml
└── README.md                  # Architecture diagram + phase-by-phase k6 benchmark table


Phase 00: Foundations & Infrastructure
Tasks:

Initialize pyproject.toml using uv with dependencies: fastapi, uvicorn[standard], asyncpg, redis, python-ulid, pydantic-settings, pyjwt, argon2-cffi, pytest, pytest-asyncio, httpx.

Create docker-compose.yml for postgres:16-alpine (port 5432) and redis:7-alpine (port 6379) with container healthchecks.

Write migrations/001_init.sql:

users: id TEXT PRIMARY KEY (ULID), handle TEXT UNIQUE NOT NULL, display_name TEXT NOT NULL, password_hash TEXT, follower_count INT DEFAULT 0, created_at TIMESTAMPTZ DEFAULT NOW().

follows: follower_id TEXT, followee_id TEXT, created_at TIMESTAMPTZ DEFAULT NOW(), PRIMARY KEY (follower_id, followee_id). Add covering index idx_follows_by_followee ON follows (followee_id, follower_id).

posts: id TEXT PRIMARY KEY (ULID), author_id TEXT NOT NULL REFERENCES users(id), body TEXT NOT NULL, deleted_at TIMESTAMPTZ, created_at TIMESTAMPTZ DEFAULT NOW().

Build app/shared/ (config.py, db.py asyncpg pool, kv.py redis pool, ulid_gen.py, structured JSON logger) and Makefile.

Verification: make up && make migrate starts Postgres and Redis healthy and applies all tables without errors.

Phase 01: Core Domain & Bulk Seeder
Tasks:

Implement core write endpoints in app/api_server:

POST /users: Create user with ULID.

POST /users/{id}/follow & DELETE /users/{id}/follow: Idempotent (INSERT ... ON CONFLICT DO NOTHING), atomically updating users.follower_count inside the same transaction.

POST /posts & DELETE /posts/{id}: Insert post with ULID; soft-delete via deleted_at = NOW().

Write scripts/seed.py using asyncpg copy_records_to_table to bulk-load 100,000 users, ~1,000,000 follow edges (power-law distribution), one celebrity account with 100,000 followers, and initial posts in under 15 seconds.

Verification: Integration tests confirm idempotent follows and accurate follower_count; make seed populates 100k users cleanly.

Phase 02: Naive Pull Feed & Baseline Benchmark
Tasks:

Implement GET /feed in app/api_server using a direct PostgreSQL JOIN across posts, follows, and users.

Enforce keyset pagination (WHERE posts.id < $cursor ORDER BY posts.id DESC LIMIT $limit — strictly no OFFSET).

Add HTTP middleware injecting X-Response-Time-Ms and X-DB-Queries headers on every response.

Write loadtest/baseline.js (k6) simulating 100 concurrent users paginating through GET /feed. Run it and log the naive SQL p50/p99 latency in README.md.

Verification: k6 run loadtest/baseline.js completes and records baseline p99 latency.

Phase 03: Event Stream & Fanout-on-Write Worker
Tasks:

Update POST /posts in app/api_server to publish a post.created event to a Redis Stream (XADD stream:post_created * post_id <id> author_id <id>).

Build app/fanout_worker as a standalone async worker using Redis Streams consumer groups (XGROUP CREATE + XREADGROUP with BLOCK and XACK after completion):

Write ZADD author_posts:<author_id> <ulid_ts> <post_id> in Redis for every post.

Page through follows in batches of 1,000 (ORDER BY follower_id).

Use redis.pipeline() to run ZADD timeline:<follower_id> <ulid_ts> <post_id> + ZREMRANGEBYRANK (trim timelines to max 500 items).

Update GET /feed to read post IDs from ZREVRANGEBYSCORE timeline:<viewer_id> and batch-hydrate posts/authors from Postgres (WHERE id = ANY($1)).

Re-run k6 run loadtest/baseline.js and record the latency improvement in README.md.

Verification: Killing fanout_worker mid-run and restarting recovers unacked messages via XAUTOCLAIM with 0 lost or duplicate timeline entries; k6 p99 read latency drops sharply vs. Phase 02.

Phase 04: Hybrid Cutover (Solving the Celebrity Bottleneck)
Tasks:

Run loadtest/viral.js triggering a post from the 100,000-follower celebrity account and record the fanout stall time.

Add FANOUT_THRESHOLD=10000 in app/shared/config.py.

Update app/fanout_worker: if author.follower_count >= FANOUT_THRESHOLD, write only to author_posts:<author_id> and skip pushing to follower timelines (0 follower writes).

Update GET /feed in app/api_server to perform Hybrid Read-Time Merging:

Read viewer's pre-pushed IDs from timeline:<viewer_id>.

Query celebrity accounts (follower_count >= FANOUT_THRESHOLD) followed by the viewer, pipeline ZREVRANGE calls to their author_posts:<celeb_id> keys, and merge all sorted ID lists in memory using heapq.merge (descending ULID order).

Deduplicate, slice to limit, and batch-hydrate posts/authors.

Re-run loadtest/viral.js and record the before/after metrics in README.md and docs/adr-001-threshold.md.

Verification: Celebrity post fanout completes in < 5 ms (0 follower writes) while followers still see the celebrity's post immediately in GET /feed.

Phase 05: Post Caching & Singleflight Stampede Protection
Tasks:

Add a Redis hash/JSON cache (post:<post_id>, user:<user_id>, TTL 5 minutes) for hydrated post and author payloads in app/api_server, invalidated on DELETE /posts/{id}.

Implement app/shared/singleflight.py (dict[str, asyncio.Future]) wrapping cache-miss database hydration so if 200 concurrent readers request an uncached viral post simultaneously, only 1 Postgres query executes while the other 199 await the same Future.

Verification: Unit/concurrency test firing 200 simultaneous requests for an uncached post asserts exactly 1 database query executed; k6 read throughput increases further.

Phase 06: Auth & Redis Lua Rate Limiting
Tasks:

Implement POST /auth/register and POST /auth/login issuing JWT access tokens. Offload Argon2 password hashing/verification to await asyncio.to_thread(...) so CPU work never blocks the asyncio event loop; use a dummy hash check on unknown handles to prevent timing-based user enumeration.

Implement an atomic Redis Lua Token-Bucket Rate Limiter (app/shared/ratelimit.py) applied as a FastAPI dependency on POST /posts and GET /feed (returning 429 Too Many Requests with Retry-After when bucket tokens hit 0).

Verification: Concurrency test firing 100 parallel requests against a 20-token bucket allows exactly 20 requests and rejects 80 with HTTP 429.

Phase 07: Circuit Breaker, Chaos Testing & Final Documentation
Tasks:

Implement a Circuit Breaker (CLOSED -> OPEN -> HALF_OPEN) wrapping Redis reads in GET /feed: if Redis raises connection/timeout errors 3 times within 10 seconds, trip OPEN for 15 seconds and fall back automatically to the Phase 02 keyset-paginated Postgres query (X-Feed-Source: postgres-fallback header).

Add GET /healthz (liveness) and GET /readyz (Postgres + Redis readiness probe).

Run live chaos verification: execute k6 run loadtest/baseline.js while running docker stop redis mid-test; confirm 0% failed requests via Postgres fallback, then docker start redis and verify automatic recovery back to Redis.

Finalize README.md with an architecture diagram, setup commands, and the complete Phase 02–07 k6 benchmark comparison table.

Verification: pytest passes all unit and integration tests; live docker stop redis chaos test completes with 0 HTTP 5xx errors.