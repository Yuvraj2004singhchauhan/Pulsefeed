SHELL := /bin/bash

COMPOSE := docker compose
K6 ?= k6

.PHONY: up down logs ps migrate seed psql run-api run-worker backfill viewers loadtest viral test

## Start Postgres and Redis and block until both healthchecks pass.
up:
	$(COMPOSE) up -d --wait

down:
	$(COMPOSE) down

logs:
	$(COMPOSE) logs -f

ps:
	$(COMPOSE) ps

## Apply pending SQL migrations from migrations/*.sql.
migrate:
	uv run python scripts/migrate.py

## Bulk-load 100k users, ~1M follow edges and their posts (truncates first).
seed:
	uv run python scripts/seed.py

psql:
	$(COMPOSE) exec postgres psql -U postgres -d pulsefeed

## Serve the API with autoreload on http://localhost:8000
run-api:
	uv run uvicorn app.api_server.main:app --reload --port 8000

## Fanout-on-write worker: consumes stream:post_created into Redis timelines.
run-worker:
	uv run python -m app.fanout_worker

## Rebuild Redis timelines from the Postgres posts/follows dataset.
backfill:
	uv run python scripts/backfill_timelines.py

## Export seeded viewer ids for the k6 load tests.
viewers:
	uv run python scripts/export_viewers.py

## k6 baseline: 100 VUs paginating through GET /feed.
loadtest: viewers
	$(K6) run loadtest/baseline.js

## k6 viral: celebrity post while followers read GET /feed.
viral: viewers
	$(K6) run loadtest/viral.js

test:
	uv run pytest
