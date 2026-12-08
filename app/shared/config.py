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
    redis_max_connections: int = 50

    jwt_secret: str = "dev-insecure-change-me"
    jwt_algorithm: str = "HS256"
    jwt_ttl_seconds: int = 60 * 60 * 24


@lru_cache
def get_settings() -> Settings:
    return Settings()
