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
scripts/        migrate.py, seed.py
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
make test      # pytest
make down
```

Configuration comes from environment variables or `.env` (see `app/shared/config.py`):
`DATABASE_URL`, `REDIS_URL`, `LOG_LEVEL`, `JWT_SECRET`. The local `.env` pins:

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

### Phase 02+ — pending
