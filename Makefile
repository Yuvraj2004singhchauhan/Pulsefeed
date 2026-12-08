SHELL := /bin/bash

COMPOSE := docker compose

.PHONY: up down logs ps migrate seed psql run-api test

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

test:
	uv run pytest
