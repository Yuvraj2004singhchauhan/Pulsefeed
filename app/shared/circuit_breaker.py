"""Phase 07: async circuit breaker for the Redis read path of ``GET /feed``.

States::

    CLOSED ──(3 transport failures within 10 s)──▶ OPEN
      ▲                                             │
      │                                        (15 s cooldown)
      │                                             ▼
      └──────────(probe succeeds)──────────── HALF_OPEN
                                                    │
                                            (probe fails)
                                                    ▼
                                                  OPEN

``CLOSED`` sends every call to Redis. ``OPEN`` fails fast so the caller falls
back to Postgres without paying a connection timeout. ``HALF_OPEN`` lets exactly
one probe through: success closes the breaker, failure reopens it for another
cooldown.

The breaker stores only failure timestamps in a sliding window. It is not a
lock: everything runs on one asyncio event loop, so the state transitions are
atomic between awaits.
"""

from __future__ import annotations

import asyncio
import time
from collections import deque
from enum import Enum
from typing import Callable

import redis.asyncio as redis

# Errors that mean "the Redis hop is broken", as opposed to "this command was
# wrong". Only these count toward the failure threshold.
TRANSPORT_ERRORS: tuple[type[BaseException], ...] = (
    redis.ConnectionError,
    redis.TimeoutError,
    OSError,
    asyncio.TimeoutError,
)


def is_transport_error(exc: BaseException) -> bool:
    """True when ``exc`` means Redis was unreachable, slow, or dropped the link."""
    return isinstance(exc, TRANSPORT_ERRORS)


class BreakerState(str, Enum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class CircuitBreaker:
    """Trip after N failures in a window, then probe after a cooldown."""

    def __init__(
        self,
        name: str = "redis",
        *,
        failure_threshold: int = 3,
        window_seconds: float = 10.0,
        cooldown_seconds: float = 15.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.name = name
        self.failure_threshold = failure_threshold
        self.window_seconds = window_seconds
        self.cooldown_seconds = cooldown_seconds
        self._clock = clock
        self._state = BreakerState.CLOSED
        self._failures: deque[float] = deque()
        self._opened_at = 0.0
        self._probe_in_flight = False
        # Counters for logs and tests.
        self.trips = 0
        self.probes = 0

    # -- state -----------------------------------------------------------

    def _advance(self) -> None:
        """Move OPEN -> HALF_OPEN once the cooldown has elapsed."""
        if (
            self._state is BreakerState.OPEN
            and self._clock() - self._opened_at >= self.cooldown_seconds
        ):
            self._state = BreakerState.HALF_OPEN
            self._probe_in_flight = False

    @property
    def state(self) -> BreakerState:
        self._advance()
        return self._state

    def allow(self) -> bool:
        """True when the next Redis call may run.

        While HALF_OPEN only one caller gets through; the others share the
        fallback path so a broken probe cannot be retried by a stampede.
        """
        self._advance()
        if self._state is BreakerState.CLOSED:
            return True
        if self._state is BreakerState.HALF_OPEN:
            if self._probe_in_flight:
                return False
            self._probe_in_flight = True
            self.probes += 1
            return True
        return False

    # -- outcomes --------------------------------------------------------

    def record_success(self) -> None:
        """A Redis call worked: close the breaker.

        Old failures are only pruned by the window, not cleared, so the rule
        stays literal: three transport failures inside ten seconds trip it.
        """
        self._state = BreakerState.CLOSED
        self._opened_at = 0.0
        self._probe_in_flight = False
        now = self._clock()
        while self._failures and now - self._failures[0] > self.window_seconds:
            self._failures.popleft()

    def record_failure(self) -> bool:
        """A Redis call failed. Return True when this failure opened the breaker."""
        now = self._clock()
        if self._state is BreakerState.HALF_OPEN:
            self._trip(now)
            return True
        if self._state is BreakerState.OPEN:
            return False
        self._failures.append(now)
        while self._failures and now - self._failures[0] > self.window_seconds:
            self._failures.popleft()
        if len(self._failures) >= self.failure_threshold:
            self._trip(now)
            return True
        return False

    def _trip(self, now: float) -> None:
        self._state = BreakerState.OPEN
        self._opened_at = now
        self._failures.clear()
        self._probe_in_flight = False
        self.trips += 1

    def reset(self) -> None:
        """Return to the initial CLOSED state (tests and process restarts)."""
        self._state = BreakerState.CLOSED
        self._failures.clear()
        self._opened_at = 0.0
        self._probe_in_flight = False
        self.trips = 0
        self.probes = 0

    def snapshot(self) -> dict[str, object]:
        """State plus failure count, for health output and tests."""
        return {
            "name": self.name,
            "state": self.state.value,
            "failures": len(self._failures),
            "cooldown_seconds": self.cooldown_seconds,
        }
