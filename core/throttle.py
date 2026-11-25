"""Token-bucket rate limiting, concurrency admission control, and circuit breaking."""
import asyncio
import logging
import math
import time

log = logging.getLogger("throttle")

_TOKEN_BUCKET_LUA = """
local key      = KEYS[1]
local rate     = tonumber(ARGV[1])
local capacity = tonumber(ARGV[2])
local cost     = tonumber(ARGV[3])

-- Use Redis time so concurrent workers cannot reorder client timestamps
-- and inflate token refills.
local now = redis.call('TIME')
local now_ms = now[1] * 1000 + math.floor(now[2] / 1000)

local state    = redis.call('HMGET', key, 'tokens', 'ts')
local tokens   = tonumber(state[1])
local ts       = tonumber(state[2])

if tokens == nil or ts == nil then
  tokens = capacity
  ts = now_ms
end

local elapsed = math.max(0, now_ms - ts) / 1000.0
tokens = math.min(capacity, tokens + elapsed * rate)

local allowed = 0
if tokens >= cost then
  tokens = tokens - cost
  allowed = 1
end

redis.call('HSET', key, 'tokens', tokens, 'ts', now_ms)
redis.call('PEXPIRE', key, math.ceil(capacity / rate * 1000) + 2000)
return {allowed, math.floor(tokens)}
"""


class TokenBucket:
    """In-memory token bucket used when Redis is unavailable."""

    __slots__ = ("rate", "capacity", "_tokens", "_ts")

    def __init__(self, rate_per_second: float, capacity: float):
        self.rate = float(rate_per_second)
        self.capacity = float(capacity)
        self._tokens = float(capacity)
        self._ts = time.monotonic()

    def consume(self, cost: float = 1.0) -> bool:
        now = time.monotonic()
        self._tokens = min(self.capacity, self._tokens + (now - self._ts) * self.rate)
        self._ts = now
        if self._tokens >= cost:
            self._tokens -= cost
            return True
        return False

    @property
    def retry_after(self) -> float:
        if self.rate <= 0:
            return 0.0
        return max(0.0, (1.0 - self._tokens) / self.rate)


class RateLimiter:
    """Redis-backed per-key rate limiting with a sharded local fallback."""

    RETRY_AFTER_SECONDS = 1.0

    def __init__(self, redis_client=None, rate_per_second: int = 0,
                 burst: int = 0, namespace="lb:rl", shards: int = 1):
        self.redis = redis_client
        self.rate = int(rate_per_second)
        self.capacity = float(burst or max(1, int(math.ceil(self.rate))))
        self.namespace = namespace
        self.shards = max(1, int(shards))
        self.local_rate = max(1.0, self.rate / self.shards)
        self.local_capacity = max(1.0, self.capacity / self.shards)
        self._local = {}
        self._script_sha = None
        self._redis_retry_at = 0.0
        self.redis_errors = 0
        self.rejected = 0
        self.enabled = self.rate > 0

    @property
    def distributed(self) -> bool:
        """Return whether Redis is configured and its retry cooldown has elapsed."""
        return self.redis is not None and time.monotonic() >= self._redis_retry_at

    async def allow(self, key: str) -> bool:
        if not self.enabled:
            return True
        if self.redis is not None and self.distributed:
            try:
                allowed = await self._redis_consume(key)
                if not allowed:
                    self.rejected += 1
                return allowed
            except Exception as exc:
                # Retry Redis after a cooldown; pool exhaustion may be transient.
                self._redis_retry_at = time.monotonic() + self.RETRY_AFTER_SECONDS
                self.redis_errors += 1
                if self.redis_errors == 1 or self.redis_errors % 100 == 0:
                    log.warning(f"rate limiter: redis call failed "
                                f"({exc.__class__.__name__}), using local buckets "
                                f"for {self.RETRY_AFTER_SECONDS}s "
                                f"(effective local cap={self.local_rate:,.0f}/s per worker)")
        bucket = self._local.get(key)
        if bucket is None:
            bucket = self._local[key] = TokenBucket(self.local_rate, self.local_capacity)
        ok = bucket.consume()
        if not ok:
            self.rejected += 1
        return ok

    async def _redis_consume(self, key: str) -> bool:
        args = (self.rate, self.capacity, 1)
        if self._script_sha is None:
            self._script_sha = await self.redis.script_load(_TOKEN_BUCKET_LUA)
        try:
            res = await self.redis.evalsha(self._script_sha, 1,
                                           f"{self.namespace}:{key}", *args)
        except Exception as exc:
            if "NOSCRIPT" not in str(exc):
                raise
            self._script_sha = await self.redis.script_load(_TOKEN_BUCKET_LUA)
            res = await self.redis.evalsha(self._script_sha, 1,
                                           f"{self.namespace}:{key}", *args)
        return bool(int(res[0]))

    @property
    def retry_after(self) -> float:
        return 1.0 / self.rate if self.rate else 0.0

    def snapshot(self) -> dict:
        return {"enabled": self.enabled,
                "rps_per_client": self.rate,
                "distributed": self.distributed,
                "shards": self.shards if self.enabled else 0,
                "local_fallback_rps_per_worker": round(self.local_rate, 1),
                "rejected": self.rejected,
                "redis_errors": self.redis_errors}

    def reset(self):
        self._local.clear()


class ConcurrencyGuard:
    """Limit concurrent in-flight work through admission control."""

    def __init__(self, max_inflight: int = 2000):
        self.max_inflight = int(max_inflight)
        self._current = 0
        self.rejected = 0

    @property
    def inflight(self) -> int:
        return self._current

    def try_acquire(self) -> bool:
        if self._current >= self.max_inflight:
            self.rejected += 1
            return False
        self._current += 1
        return True

    def release(self):
        self._current = max(0, self._current - 1)


class CircuitBreaker:
    """Track per-backend failures with closed, open, and half-open recovery states."""

    CLOSED, OPEN, HALF_OPEN = "closed", "open", "half_open"

    def __init__(self, name: str, fail_threshold: int = 3,
                 cooldown: float = 5.0, probe_successes: int = 2):
        self.name = name
        self.fail_threshold = max(1, int(fail_threshold))
        self.cooldown = float(cooldown)
        self.probe_successes = max(1, int(probe_successes))
        self.state = self.CLOSED
        self.consecutive_failures = 0
        self._opened_at = 0.0
        self._probes_ok = 0
        self._probe_in_flight = False
        self.trips = 0

    @property
    def available(self) -> bool:
        """Check request eligibility, entering half-open state after cooldown."""
        if self.state == self.CLOSED:
            return True
        if self.state == self.OPEN:
            if time.monotonic() - self._opened_at >= self.cooldown:
                self.state = self.HALF_OPEN
                self._probes_ok = 0
                log.info(f"circuit {self.name}: OPEN -> HALF_OPEN (probing)")
                return True
            return False
        return not self._probe_in_flight

    def acquire(self) -> bool:
        """Reserve the single probe slot allowed while the circuit is half-open."""
        if not self.available:
            return False
        if self.state == self.HALF_OPEN:
            if self._probe_in_flight:
                return False
            self._probe_in_flight = True
        return True

    def record_success(self):
        self.consecutive_failures = 0
        if self.state == self.HALF_OPEN:
            self._probes_ok += 1
            self._probe_in_flight = False
            if self._probes_ok >= self.probe_successes:
                self.state = self.CLOSED
                log.info(f"circuit {self.name}: HALF_OPEN -> CLOSED (recovered)")
        else:
            self.state = self.CLOSED

    def record_failure(self):
        self._probe_in_flight = False
        self.consecutive_failures += 1
        if self.state == self.HALF_OPEN:
            self._trip()
        elif self.consecutive_failures >= self.fail_threshold and self.state == self.CLOSED:
            self._trip()

    def _trip(self):
        self.state = self.OPEN
        self._opened_at = time.monotonic()
        self.trips += 1
        log.warning(f"circuit {self.name}: -> OPEN for {self.cooldown}s "
                    f"(after {self.consecutive_failures} consecutive failures)")

    def snapshot(self) -> dict:
        return {"state": self.state, "failures": self.consecutive_failures,
                "trips": self.trips}
