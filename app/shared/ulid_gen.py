"""ULID generation helpers: lexicographically sortable, timestamp-prefixed ids."""

from __future__ import annotations

from datetime import datetime

from ulid import ULID


def new_ulid() -> str:
    """Return a new ULID string, sortable by creation time."""
    return str(ULID())


def ulid_from_datetime(value: datetime) -> str:
    """Return a ULID for an explicit timestamp (useful for seeding)."""
    return str(ULID.from_datetime(value))
