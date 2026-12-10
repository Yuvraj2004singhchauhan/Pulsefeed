"""ULID generation helpers: lexicographically sortable, timestamp-prefixed ids."""

from __future__ import annotations

from datetime import datetime

from ulid import ULID

_CROCKFORD = {char: index for index, char in enumerate("0123456789ABCDEFGHJKMNPQRSTVWXYZ")}


def new_ulid() -> str:
    """Return a new ULID string, sortable by creation time."""
    return str(ULID())


def ulid_from_datetime(value: datetime) -> str:
    """Return a ULID for an explicit timestamp (useful for seeding)."""
    return str(ULID.from_datetime(value))


def ulid_timestamp_ms(ulid: str) -> int:
    """Decode the 48-bit millisecond timestamp prefix of a ULID string.

    This is the score stored in the Redis sorted sets: two posts created in the
    same millisecond get the same score and Redis then orders their (unique)
    members lexicographically, which is still ULID/time order.
    """
    timestamp = 0
    for char in ulid[:10].upper():
        timestamp = (timestamp << 5) | _CROCKFORD[char]
    return timestamp
