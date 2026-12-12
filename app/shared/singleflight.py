"""In-process request coalescing (singleflight).

A cache miss on a viral post makes every concurrent reader run the same
hydration query. ``Singleflight.do`` keeps one ``asyncio.Future`` per key: the
first caller runs the loader, and every caller that arrives while it is in
flight awaits that same future instead of duplicating the work.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any, TypeVar

T = TypeVar("T")


def _consume(future: asyncio.Future[Any]) -> None:
    """Mark a failure as retrieved even when no follower awaited it.

    Awaiting the future still raises; this only silences asyncio's
    "exception was never retrieved" warning when the leader was alone.
    """
    if not future.cancelled():
        future.exception()


class Singleflight:
    """Coalesce concurrent calls that share a key into one execution."""

    def __init__(self) -> None:
        self._flights: dict[str, asyncio.Future[Any]] = {}

    @property
    def inflight(self) -> int:
        """Number of loads currently being awaited by someone."""
        return len(self._flights)

    async def do(self, key: str, fn: Callable[[], Awaitable[T]]) -> T:
        """Run ``fn`` once for ``key`` while other callers await its result."""
        flight = self._flights.get(key)
        if flight is not None:
            return await asyncio.shield(flight)

        flight = asyncio.get_running_loop().create_future()
        flight.add_done_callback(_consume)
        self._flights[key] = flight
        try:
            result = await fn()
        except asyncio.CancelledError:
            self._forget(key, flight)
            flight.cancel()
            raise
        except BaseException as exc:
            self._forget(key, flight)
            if not flight.done():
                flight.set_exception(exc)
            raise
        else:
            self._forget(key, flight)
            if not flight.done():
                flight.set_result(result)
            return result

    def _forget(self, key: str, flight: asyncio.Future[Any]) -> None:
        if self._flights.get(key) is flight:
            del self._flights[key]
