"""Phase 06: atomic Redis Lua token-bucket rate limiter.

Refill and deduction happen inside one Lua script, so Redis runs the whole
read-modify-write as one atomic command: 100 requests that arrive together
against a 20-token bucket get exactly 20 allowed and 80 rejected. No lock, no
WATCH, no race between GET and SET.

The limiter is also a FastAPI dependency (``rate_limit``) applied to
``POST /posts`` and ``GET /feed``. When the bucket is empty the request fails
with ``429 Too Many Requests`` and a ``Retry-After`` header in whole seconds.

Load tests can bypass it: set ``RATE_LIMIT_ENABLED=false`` on the API process,
or set ``RATE_LIMIT_BYPASS_TOKEN`` and send the same value in an
``X-RateLimit-Bypass`` header (``RL_BYPASS=... k6 run ...``).
"""

from __future__ import annotations

from dataclasses import dataclass

import redis.asyncio as redis
from fastapi import HTTPException, Request, status

from app.shared.circuit_breaker import is_transport_error
from app.shared.config import get_settings
from app.shared.kv import get_kv
from app.shared.logger import get_logger
from app.shared.security import token_subject

logger = get_logger(__name__)

# KEYS[1] bucket hash, ARGV[1] capacity, ARGV[2] refill per second, ARGV[3] cost.
# Redis' own clock is the time source, so every API process refills the same
# bucket from the same clock.
TOKEN_BUCKET_SCRIPT = """
local capacity = tonumber(ARGV[1])
local refill   = tonumber(ARGV[2])
local cost     = tonumber(ARGV[3])

local now = redis.call('TIME')
local now_ms = tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000)

local stored = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(stored[1])
local ts     = tonumber(stored[2])

if tokens == nil then tokens = capacity end
if ts == nil then ts = now_ms end

local elapsed = now_ms - ts
if elapsed > 0 then
  tokens = math.min(capacity, tokens + (elapsed * refill) / 1000)
end

local allowed = 0
local retry_ms = 0
if tokens >= cost then
  tokens = tokens - cost
  allowed = 1
elseif refill > 0 then
  retry_ms = math.ceil(((cost - tokens) * 1000) / refill)
else
  retry_ms = 1000
end

redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', now_ms)

local ttl = 1000
if refill > 0 then
  ttl = math.ceil((capacity / refill) * 1000) + 1000
end
redis.call('PEXPIRE', KEYS[1], ttl)

return {allowed, math.floor(tokens), retry_ms}
"""


@dataclass(frozen=True)
class RateLimitResult:
    """Outcome of one bucket check."""

    allowed: bool
    remaining: int
    # Seconds until the next token exists; 0 when the request was allowed.
    retry_after: int


class TokenBucketLimiter:
    """A token bucket held in one Redis hash per key."""

    def __init__(
        self,
        capacity: int,
        refill_per_second: float,
        cost: int = 1,
        prefix: str = "ratelimit",
    ) -> None:
        self.capacity = max(1, capacity)
        self.refill_per_second = max(0.0, refill_per_second)
        self.cost = max(1, cost)
        self.prefix = prefix

    def key(self, identity: str) -> str:
        return f"{self.prefix}:{identity}"

    async def acquire(self, kv: redis.Redis, identity: str) -> RateLimitResult:
        """Take ``cost`` tokens from ``identity``'s bucket, atomically."""
        script = _script_for(kv)
        allowed, remaining, retry_ms = await script(
            keys=[self.key(identity)],
            args=[self.capacity, self.refill_per_second, self.cost],
        )
        return RateLimitResult(
            allowed=bool(allowed),
            remaining=int(remaining),
            retry_after=0 if allowed else max(1, -(-int(retry_ms) // 1000)),
        )


def _script_for(kv: redis.Redis) -> redis.client.Script:
    """Register the Lua script once per Redis client (EVALSHA afterwards)."""
    script = getattr(kv, "_token_bucket_script", None)
    if script is None:
        script = kv.register_script(TOKEN_BUCKET_SCRIPT)
        # Cached on the client so a reconnected client gets a fresh registration.
        setattr(kv, "_token_bucket_script", script)
    return script


def request_identity(request: Request) -> str:
    """Bucket identity: the bearer user if any, else the viewer, else the client IP."""
    header = request.headers.get("authorization", "")
    if header.lower().startswith("bearer "):
        subject = token_subject(header[7:].strip())
        if subject is not None:
            return f"user:{subject}"
    viewer_id = request.query_params.get("viewer_id")
    if viewer_id:
        return f"viewer:{viewer_id}"
    client = request.client
    return f"ip:{client.host if client is not None else 'unknown'}"


async def rate_limit(request: Request) -> None:
    """FastAPI dependency: charge one token, or answer 429 with Retry-After."""
    settings = get_settings()
    if not settings.rate_limit_enabled:
        return
    bypass = settings.rate_limit_bypass_token
    if bypass and request.headers.get("x-ratelimit-bypass") == bypass:
        return

    limiter = TokenBucketLimiter(
        settings.rate_limit_capacity,
        settings.rate_limit_refill_per_second,
        cost=settings.rate_limit_cost,
    )
    try:
        result = await limiter.acquire(get_kv(), request_identity(request))
    except Exception as exc:
        # Phase 07: an outage of the rate-limit store must not take the API
        # down. Postgres still serves the request; only limiting is skipped.
        if not is_transport_error(exc):
            raise
        logger.warning(
            "rate limiter unavailable; allowing request",
            extra={"error": type(exc).__name__},
        )
        return
    if not result.allowed:
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail="rate limit exceeded",
            headers={"Retry-After": str(result.retry_after)},
        )
