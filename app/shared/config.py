"""Environment-driven configuration, loaded once per process."""

from __future__ import annotations

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_name: str = "pulsefeed"
    environment: str = "development"
    log_level: str = "INFO"

    # Host port 5433: a native PostgreSQL owns 5432 on the dev machine.
    database_url: str = "postgresql://postgres:postgres@localhost:5433/pulsefeed"
    db_pool_min_size: int = 5
    db_pool_max_size: int = 20
    db_command_timeout: float = 30.0

    redis_url: str = "redis://localhost:6379/0"
    # One connection per in-flight request is the worst case; Phase 05 tests
    # fire 200 concurrent feed reads at a cold cache.
    redis_max_connections: int = 200
    # A stopped or paused Redis must surface as an error quickly so the Phase 07
    # breaker can open and GET /feed can fall back; no request may hang.
    redis_socket_timeout: float = 1.0
    redis_socket_connect_timeout: float = 1.0

    # Phase 03: fanout-on-write.
    post_stream: str = "stream:post_created"
    fanout_group: str = "fanout"
    # Empty means "<hostname>-<pid>"; every worker process gets its own name.
    fanout_consumer: str = ""
    fanout_read_batch: int = 10
    fanout_read_block_ms: int = 1000
    # A pending entry idle for this long is reclaimed from a dead consumer.
    fanout_claim_idle_ms: int = 30_000
    follow_page_size: int = 1_000
    timeline_max_length: int = 500

    # Phase 04: hybrid cutover. Authors at or above this follower count are not
    # pre-pushed to follower timelines; followers merge their posts at read time.
    fanout_threshold: int = 10_000

    # Phase 05: hydrated post/author payloads live in Redis for this long.
    cache_ttl_seconds: int = 5 * 60

    # Set a random 32+ byte secret in production; HS256 wants at least 32 bytes.
    jwt_secret: str = "dev-insecure-change-me-please-use-env-var"
    jwt_algorithm: str = "HS256"
    jwt_ttl_seconds: int = 60 * 60 * 24

    # Phase 06: Lua token bucket on POST /posts and GET /feed. 1000 burst with
    # 200 tokens/s is generous for the API but small enough to be a real limit;
    # set RATE_LIMIT_ENABLED=false (or a bypass token) for k6 runs.
    rate_limit_enabled: bool = True
    rate_limit_capacity: int = 1000
    rate_limit_refill_per_second: float = 200.0
    rate_limit_cost: int = 1
    # Non-empty: requests carrying this X-RateLimit-Bypass header skip the check.
    rate_limit_bypass_token: str = ""

    # Phase 07: circuit breaker around the Redis read path in GET /feed.
    circuit_breaker_failure_threshold: int = 3
    circuit_breaker_window_seconds: float = 10.0
    circuit_breaker_cooldown_seconds: float = 15.0
    # /readyz gives each store this long to answer before reporting 503.
    readiness_timeout_seconds: float = 2.0


@lru_cache
def get_settings() -> Settings:
    return Settings()
