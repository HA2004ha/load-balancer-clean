import asyncio

import pytest

from core.throttle import TokenBucket, RateLimiter, ConcurrencyGuard, CircuitBreaker
from cache.redis_cache import EdgeCache


class TestTokenBucket:
    def test_burst_then_reject(self):
        b = TokenBucket(rate_per_second=10, capacity=3)
        assert [b.consume() for _ in range(4)] == [True, True, True, False]

    def test_refills_over_time(self):
        b = TokenBucket(rate_per_second=100, capacity=1)
        assert b.consume() is True
        assert b.consume() is False
        b._ts -= 0.05
        assert b.consume() is True

    def test_capacity_is_a_ceiling(self):
        b = TokenBucket(rate_per_second=1000, capacity=2)
        b._ts -= 10
        assert b.consume() and b.consume()
        assert b.consume() is False


class TestRateLimiter:
    async def test_disabled_allows_everything(self):
        assert await RateLimiter(rate_per_second=0).allow("1.2.3.4") is True

    async def test_falls_back_to_local_when_redis_is_down(self):
        class DeadRedis:
            async def script_load(self, _):
                raise ConnectionError("redis is down")

        rl = RateLimiter(redis_client=DeadRedis(), rate_per_second=5, burst=2)
        assert await rl.allow("k") is True
        assert await rl.allow("k") is True
        assert await rl.allow("k") is False
        assert rl.redis_errors == 1
        assert rl.rejected == 1

    async def test_redis_failure_is_transient_not_permanent(self):

        calls = []

        class FlakyRedis:
            def __init__(self):
                self.fail = True

            async def script_load(self, _):
                calls.append(1)
                if self.fail:
                    raise ConnectionError("pool exhausted")
                return "sha"

            async def evalsha(self, *a):
                return [1, 0]

        r = FlakyRedis()
        rl = RateLimiter(redis_client=r, rate_per_second=5, burst=5)
        await rl.allow("k")
        assert rl.distributed is False
        r.fail = False
        rl._redis_retry_at = 0.0
        assert await rl.allow("k") is True
        assert rl.distributed is True

    async def test_local_fallback_divides_the_cap_between_workers(self):

        class DeadRedis:
            async def script_load(self, _):
                raise ConnectionError("down")

        rl = RateLimiter(redis_client=DeadRedis(), rate_per_second=100,
                         burst=100, shards=10)
        assert rl.local_rate == 10
        assert rl.local_capacity == 10

    @pytest.mark.usefixtures("redis_url")
    async def test_shared_across_workers_via_redis(self, redis_url):

        import redis.asyncio as aioredis
        client = aioredis.from_url(redis_url)
        name = "lb:test:rl"
        await client.delete(name)
        a = RateLimiter(redis_client=client, rate_per_second=10, burst=2, namespace=name)
        b = RateLimiter(redis_client=client, rate_per_second=10, burst=2, namespace=name)
        assert await a.allow("ip") is True
        assert await b.allow("ip") is True
        assert await a.allow("ip") is False
        await client.delete(name)
        await client.aclose()


class TestConcurrencyGuard:
    def test_admission_control(self):
        g = ConcurrencyGuard(max_inflight=2)
        assert g.try_acquire() and g.try_acquire()
        assert g.try_acquire() is False
        assert g.rejected == 1
        g.release()
        assert g.try_acquire() is True
        assert g.inflight == 2

    def test_release_never_goes_negative(self):
        g = ConcurrencyGuard(1)
        g.release()
        assert g.inflight == 0


class TestCircuitBreaker:
    def test_opens_only_after_threshold(self):
        cb = CircuitBreaker("b", fail_threshold=3, cooldown=0.05)
        cb.record_failure()
        cb.record_failure()
        assert cb.state == cb.CLOSED and cb.available
        cb.record_failure()
        assert cb.state == cb.OPEN and cb.available is False

    def test_recovers_after_cooldown_and_probe_successes(self):

        cb = CircuitBreaker("b", fail_threshold=1, cooldown=0.0, probe_successes=2)
        cb.record_failure()
        assert cb.state == cb.OPEN
        assert cb.available is True
        cb.record_success()
        assert cb.state == cb.HALF_OPEN
        cb.record_success()
        assert cb.state == cb.CLOSED

    def test_half_open_allows_one_probe_at_a_time(self):
        cb = CircuitBreaker("b", fail_threshold=1, cooldown=0.0, probe_successes=2)
        cb.record_failure()
        assert cb.available is True
        assert cb.acquire() is True
        assert cb.available is False
        assert cb.acquire() is False
        cb.record_success()
        assert cb.available is True

    def test_failed_probe_reopens(self):
        cb = CircuitBreaker("b", fail_threshold=1, cooldown=0.0, probe_successes=2)
        cb.record_failure()
        assert cb.available
        cb.record_failure()
        assert cb.state == cb.OPEN
        assert cb.trips == 2

    def test_success_resets_failure_streak(self):
        cb = CircuitBreaker("b", fail_threshold=3)
        cb.record_failure()
        cb.record_failure()
        cb.record_success()
        cb.record_failure()
        cb.record_failure()
        assert cb.state == cb.CLOSED


class TestEdgeCacheKey:


    def test_different_authorization_gives_different_key(self):
        a = EdgeCache.make_key("GET", "/api/users", b"", {"authorization": "Bearer alice"})
        b = EdgeCache.make_key("GET", "/api/users", b"", {"authorization": "Bearer bob"})
        assert a != b

    def test_cookie_and_api_key_are_part_of_identity(self):
        base = EdgeCache.make_key("GET", "/x", b"", {})
        for name in ("cookie", "x-api-key"):
            assert EdgeCache.make_key("GET", "/x", b"", {name: "v"}) != base

    @pytest.mark.parametrize("header", ["host", "accept-encoding", "accept-language"])
    def test_representation_headers_partition_cache(self, header):
        assert EdgeCache.make_key("GET", "/x", headers={header: "a"}) != EdgeCache.make_key(
            "GET", "/x", headers={header: "b"})

    @pytest.mark.parametrize("header", [
        b"Set-Cookie: session=abc", b"Vary: *", b"Vary: X-Tenant",
        b"Cache-Control: no-cache", b"Cache-Control: max-age = 0",
    ])
    def test_session_and_unhandled_variants_are_not_stored(self, header):
        assert not EdgeCache.is_storable(b"HTTP/1.1 200 OK\r\n" + header + b"\r\n\r\n")

    def test_anonymous_requests_still_share_cache(self):
        assert (EdgeCache.make_key("GET", "/x", b"", {})
                == EdgeCache.make_key("GET", "/x", b"", {"accept": "*/*"}))

    def test_body_and_method_change_key(self):
        assert EdgeCache.make_key("GET", "/x", b"a") != EdgeCache.make_key("GET", "/x", b"b")
        assert EdgeCache.make_key("GET", "/x") != EdgeCache.make_key("HEAD", "/x")

    def test_query_string_is_part_of_key(self):

        a = EdgeCache.make_key("GET", "/x?a=1")
        b = EdgeCache.make_key("GET", "/x?a=2")
        assert a != b

        assert a.startswith("lb:cache:/x::")
        assert b.startswith("lb:cache:/x::")

    def test_path_is_readable_prefix_for_invalidation(self):
        key = EdgeCache.make_key("GET", "/api/users?page=2", b"", {})
        assert key.startswith("lb:cache:/api/users::")

    def test_only_idempotent_methods_are_cacheable(self):
        for m in ("GET", "HEAD"):
            assert EdgeCache.is_cacheable(m)
        for m in ("POST", "PUT", "PATCH", "DELETE"):
            assert EdgeCache.is_cacheable(m) is False

    def test_no_store_and_private_are_not_stored(self):
        ok = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nhi"
        assert EdgeCache.is_storable(ok)
        assert EdgeCache.is_storable(
            b"HTTP/1.1 200 OK\r\nCache-Control: no-store\r\n\r\n") is False
        assert EdgeCache.is_storable(
            b"HTTP/1.1 200 OK\r\nCache-Control: private\r\n\r\n") is False
        assert EdgeCache.is_storable(b"HTTP/1.1 500 Internal Server Error\r\n\r\n") is False


class TestEdgeCacheBehaviour:
    async def test_private_responses_are_not_shared_by_single_flight(self):
        calls = []

        async def loader():
            calls.append(1)
            number = len(calls)
            await asyncio.sleep(0.01)
            return f"HTTP/1.1 200 OK\r\nSet-Cookie: session={number}\r\n\r\n".encode()

        cache = EdgeCache(client=FakeRedis())
        responses = await asyncio.gather(*(cache.fetch("private", loader) for _ in range(3)))
        assert len(calls) == 3
        assert len(set(responses)) == 3
        assert not cache.client.store

    async def test_survives_redis_being_down(self):

        import redis.asyncio as aioredis
        client = aioredis.from_url("redis://127.0.0.1:6399/0",
                                   socket_connect_timeout=0.2, socket_timeout=0.2)
        cache = EdgeCache(client=client)
        assert await cache.get("k") is None
        await cache.set("k", b"v")
        assert cache.stats()["redis_errors"] >= 2
        await client.aclose()

    async def test_single_flight_collapses_concurrent_misses(self):
        calls = []

        async def loader():
            calls.append(1)
            await asyncio.sleep(0.05)
            return b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nhi"

        cache = EdgeCache(client=FakeRedis(), ttl_seconds=10)

        async def one():
            return await cache.fetch("lb:cache:/x::abc", loader)

        results = await asyncio.gather(*(one() for _ in range(8)))
        assert len(calls) == 1
        assert cache.coalesced == 7
        assert all(r == results[0] for r in results)


class FakeRedis:


    def __init__(self):
        self.store = {}

    async def get(self, k):
        return self.store.get(k)

    async def set(self, k, v, ex=None):
        self.store[k] = v
        return True

    async def delete(self, k):
        self.store.pop(k, None)

    async def aclose(self):
        pass
