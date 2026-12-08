"""Apply pending SQL migrations in order.

Usage: uv run python scripts/migrate.py [--database-url URL]

Each file in migrations/*.sql is applied once, inside its own transaction,
and recorded in the schema_migrations table.
"""

from __future__ import annotations

import argparse
import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import asyncpg  # noqa: E402

from app.shared.config import get_settings  # noqa: E402

MIGRATIONS_DIR = Path(__file__).resolve().parents[1] / "migrations"

TRACKING_TABLE = """
CREATE TABLE IF NOT EXISTS schema_migrations (
    filename    TEXT PRIMARY KEY,
    applied_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
)
"""


async def migrate(database_url: str) -> int:
    files = sorted(MIGRATIONS_DIR.glob("*.sql"))
    if not files:
        print(f"no migrations found in {MIGRATIONS_DIR}")
        return 0

    conn = await asyncpg.connect(database_url)
    try:
        await conn.execute(TRACKING_TABLE)
        applied = {
            row["filename"]
            for row in await conn.fetch("SELECT filename FROM schema_migrations")
        }
        pending = [f for f in files if f.name not in applied]
        if not pending:
            print("database already up to date")
            return 0

        for path in pending:
            sql = path.read_text(encoding="utf-8")
            async with conn.transaction():
                await conn.execute(sql)
                await conn.execute(
                    "INSERT INTO schema_migrations (filename) VALUES ($1)", path.name
                )
            print(f"applied {path.name}")
    finally:
        await conn.close()

    print(f"migrations complete ({len(pending)} applied)")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Apply PulseFeed SQL migrations")
    parser.add_argument(
        "--database-url",
        default=None,
        help="override DATABASE_URL from the environment/.env",
    )
    args = parser.parse_args()
    url = args.database_url or get_settings().database_url
    return asyncio.run(migrate(url))


if __name__ == "__main__":
    raise SystemExit(main())
