SHELL := /bin/bash

COMPOSE := docker compose

.PHONY: up down logs ps migrate psql test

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

psql:
	$(COMPOSE) exec postgres psql -U postgres -d pulsefeed

test:
	uv run pytest
