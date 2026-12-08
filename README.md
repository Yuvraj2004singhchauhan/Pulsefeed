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
scripts/        migrate.py (and seed.py from Phase 01)
loadtest/       k6 scenarios
docs/           architecture decision records
```

## Local development

```bash
make up        # Postgres 16 + Redis 7, waits for both healthchecks
make migrate   # applies migrations/*.sql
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

### Phase 01+ — pending
