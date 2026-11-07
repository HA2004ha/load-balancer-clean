import asyncio
import json
import socket

import pytest


def alloc_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]

from core.balancer import Backend
from core.http_proxy import HttpBalancer
from core.throttle import RateLimiter, ConcurrencyGuard
from cache.redis_cache import EdgeCache
from health.health_check import HealthChecker

DELAYED = {}


async def upstream(reader, writer, tag, delay_ms):

    try:
        while True:
            try:
                data = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=10)
            except (asyncio.IncompleteReadError, asyncio.TimeoutError, ConnectionError):
                return
            if not data:
                return
            await asyncio.sleep(delay_ms / 1000)
            body = json.dumps({"backend": tag, "delay_ms": delay_ms,
                               "seq": DELAYED.setdefault(tag, 0) + 1}).encode()
            DELAYED[tag] = DELAYED[tag] + 1
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                         b"Content-Length: " + str(len(body)).encode()
                         + b"\r\nConnection: keep-alive\r\n\r\n" + body)
            await writer.drain()
    except (ConnectionError, asyncio.IncompleteReadError):
        pass
    finally:
        try:
            writer.close()
        except Exception:
            pass


async def send(port, method="GET", path="/x", headers=None, body=b"", timeout=10):
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    h = {"host": "t", "connection": "keep-alive"}
    h.update({k.lower(): v for k, v in (headers or {}).items()})
    raw = f"{method} {path} HTTP/1.1\r\n" + "".join(f"{k}: {v}\r\n" for k, v in h.items())
    if body:
        raw += f"content-length: {len(body)}\r\n"
    writer.write(raw.encode() + b"\r\n" + body)
    await writer.drain()
    head = b""
    while b"\r\n\r\n" not in head:
        chunk = await reader.read(4096)
        if not chunk:
            break
        head += chunk
    hdr, _, rest = head.partition(b"\r\n\r\n")
    lines = hdr.split(b"\r\n")
    status = int(lines[0].split(b" ")[1])
    cl = 0
    for l in lines[1:]:
        if l.lower().startswith(b"content-length:"):
            cl = int(l.split(b":")[1])
    payload = rest
    while len(payload) < cl:
        more = await reader.read(cl - len(payload))
        if not more:
            break
        payload += more
    writer.close()
    return status, payload, hdr.decode("latin-1")


@pytest.fixture
async def stack(free_port, redis_url):

    specs = [("fast", 5), ("mid", 20), ("slow", 200)]
    servers, ports = [], []
    for tag, delay in specs:
        port = alloc_port()
        srv = await asyncio.start_server(
            lambda r, w, t=tag, d=delay: upstream(r, w, t, d), "127.0.0.1", port)
        servers.append(srv)
        ports.append(port)

    backends = [Backend("127.0.0.1", p) for p in ports]
    cache = EdgeCache(redis_url=redis_url, ttl_seconds=5)
    await cache.client.flushdb()
    lb = HttpBalancer(backends, cache,
                      rate_limiter=RateLimiter(redis_client=cache.client,
                                               rate_per_second=0),
                      guard=ConcurrencyGuard(50),
                      listen_host="127.0.0.1", listen_port=free_port,
                      fail_threshold=2, cooldown=0.3, idle_timeout=2.0)
    checker = HealthChecker(backends, interval=0.2, timeout=0.3, fail_threshold=2,
                            recover_after_successes=1)
    srv = await asyncio.start_server(lb.handle_client, "127.0.0.1", free_port)
    probe = asyncio.create_task(checker.run_forever())
    yield free_port, backends, lb, servers, cache, checker
    probe.cancel()
    checker.stop()
    srv.close()
    await srv.wait_closed()
    await lb.aclose()
    for s in servers:
        s.close()


async def test_sample_service_head_then_get_reuses_clean_connection():
    from services.user_api import UserService

    service = UserService()
    server = await asyncio.start_server(service.handle, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    balancer = HttpBalancer([Backend("127.0.0.1", port)], cache=None)
    try:
        head = await balancer._forward("HEAD", "/api/echo", {"host": "test"}, b"")
        assert head.endswith(b"\r\n\r\n")
        response = await balancer._forward("GET", "/api/echo", {"host": "test"}, b"")
        assert response.startswith(b"HTTP/1.1 200 OK")
        assert json.loads(response.split(b"\r\n\r\n", 1)[1])["backend"] == "A"
        assert balancer.pool.stats()["connections_reused"] == 1
    finally:
        await balancer.pool.close()
        server.close()
        await server.wait_closed()


class TestKeepAlive:
    @staticmethod
    async def _read_one(reader):
        head = b""
        while b"\r\n\r\n" not in head:
            chunk = await reader.read(4096)
            if not chunk:
                return None, None
            head += chunk
        hdr, _, rest = head.partition(b"\r\n\r\n")
        cl = int(next((l.split(b":")[1] for l in hdr.split(b"\r\n")
                       if l.lower().startswith(b"content-length:")), 0))
        body = rest
        while len(body) < cl:
            body += await reader.read(cl - len(body))
        return hdr, body

    async def test_connection_header_is_lb_decision_not_backends(self, stack):

        port = stack[0]
        _status, _body, hdr = await send(port, path="/conn1")
        assert "Connection: keep-alive" in hdr

    async def test_request_cap_closes_gracefully_not_silently(self, stack):

        port, _backends, lb = stack[0], stack[1], stack[2]
        lb.max_requests_per_conn = 2
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        for i in range(2):
            writer.write(f"GET /cap{i} HTTP/1.1\r\nHost: t\r\n"
                         f"Connection: keep-alive\r\n\r\n".encode())
            await writer.drain()
            hdr, _ = await self._read_one(reader)
            assert hdr is not None

        assert b"Connection: close" in hdr

        assert await reader.read(1) == b""
        writer.close()

    async def test_five_requests_on_one_tcp_connection(self, stack):
        port = stack[0]
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        ok = 0
        for i in range(5):
            writer.write(f"GET /ka{i} HTTP/1.1\r\nHost: t\r\n"
                         f"Connection: keep-alive\r\n\r\n".encode())
            await writer.drain()
            head = b""
            while b"\r\n\r\n" not in head:
                chunk = await reader.read(4096)
                if not chunk:
                    break
                head += chunk
            hdr, _, rest = head.partition(b"\r\n\r\n")
            cl = int(next((l.split(b":")[1] for l in hdr.split(b"\r\n")
                           if l.lower().startswith(b"content-length:")), 0))
            body = rest
            while len(body) < cl:
                body += await reader.read(cl - len(body))
            assert b"HTTP/1.1 200" in hdr
            ok += 1
        writer.close()
        assert ok == 5

        assert stack[2].pool.stats()["connections_created"] >= 1
        assert stack[2].pool.stats()["connections_reused"] >= 1


class TestRoutingBehaviour:
    async def test_slow_node_is_avoided(self, stack):
        port, backends, lb = stack[0], stack[1], stack[2]
        for i in range(24):
            await send(port, path=f"/avoid{i}")
        counts = [b.requests for b in backends]
        slow_idx = max(range(3), key=lambda i: backends[i].latency_ms)
        assert counts[slow_idx] <= counts[min(range(3), key=lambda i: backends[i].latency_ms)]
        assert counts[slow_idx] <= 6

    async def test_dead_node_is_skipped_then_recovers(self, stack):

        port, backends, lb, servers = stack[0], stack[1], stack[2], stack[3]
        victim = backends[0]
        servers[0].close()
        await servers[0].wait_closed()

        statuses = []
        for i in range(10):
            st, _, _ = await send(port, path=f"/dead{i}")
            statuses.append(st)


        assert statuses[0] == 502, f"the first request should fail: {statuses}"
        assert 502 not in statuses[2:], f"errors continue after circuit trip: {statuses}"
        assert victim.failures >= 1


        await asyncio.sleep(0.5)
        revived = await asyncio.start_server(
            lambda r, w: upstream(r, w, "fast", 5), "127.0.0.1", victim.port)
        servers.append(revived)
        await asyncio.sleep(1.0)                      # cooldown circuit

        got_victim = 0
        for i in range(24):
            st, body, _ = await send(port, path=f"/back{i}")
            if st == 200 and b'"fast"' in body:
                got_victim += 1
        revived.close()
        assert got_victim > 0, "recovered backend did not rejoin rotation"
        assert victim.healthy is True
        assert victim.breaker.state == victim.breaker.CLOSED


class TestEdgeCache:
    async def test_repeated_get_is_served_from_cache(self, stack):
        port, lb = stack[0], stack[2]
        st1, body1, _ = await send(port, path="/cache/me")
        before = lb.cache.hits + lb.cache.misses
        st2, body2, _ = await send(port, path="/cache/me")
        assert st1 == st2 == 200
        assert body1 == body2
        assert lb.cache.hits == 1

    async def test_two_identities_do_not_share_cache_entry(self, stack):

        port, lb = stack[0], stack[2]
        _, alice, _ = await send(port, path="/profile",
                                 headers={"authorization": "Bearer alice-TOKEN"})
        _, bob, _ = await send(port, path="/profile",
                               headers={"authorization": "Bearer bob-TOKEN"})
        assert json.loads(alice)["seq"] != json.loads(bob)["seq"]
        keys = await lb.cache.client.keys("lb:cache:*")
        assert len(keys) >= 2

    async def test_post_invalidates_the_cached_path(self, stack):
        port, lb = stack[0], stack[2]
        await send(port, path="/api/items")
        assert await lb.cache.client.exists(EdgeCache.make_key("GET", "/api/items", b"", {"host": "t"}))
        await send(port, method="POST", path="/api/items", body=b'{"a":1}')
        assert not await lb.cache.client.exists(EdgeCache.make_key("GET", "/api/items", b"", {"host": "t"}))

    async def test_concurrent_identical_misses_reach_backend_once(self, stack):
        port, lb = stack[0], stack[2]
        await lb.cache.client.flushdb()
        before = sum(b.requests for b in stack[1])
        results = await asyncio.gather(*(send(port, path="/stampede") for _ in range(12)))
        after = sum(b.requests for b in stack[1])
        assert all(r[0] == 200 for r in results)
        assert after - before <= 2, f"cache stampede: {after - before} requests to backend"

    async def test_disabled_cache_forwards_every_request(self, stack):

        port, lb = stack[0], stack[2]
        coalesced_before = lb.cache.coalesced
        lb.cache.enabled = False
        await lb.cache.client.flushdb()
        before = sum(b.requests for b in stack[1])
        results = await asyncio.gather(*(send(port, path="/nocache") for _ in range(10)))
        after = sum(b.requests for b in stack[1])
        assert all(r[0] == 200 for r in results)
        assert after - before == 10, "requests coalesced while caching was disabled"
        assert lb.cache.coalesced == coalesced_before
        assert await lb.cache.client.keys("lb:cache:*") == []


class TestThrottling:
    async def test_rate_limit_returns_429(self, stack):
        port, lb = stack[0], stack[2]
        lb.rate_limiter.rate = 5
        lb.rate_limiter.capacity = 3.0
        lb.rate_limiter.enabled = True
        await lb.rate_limiter.redis.delete("lb:rl:127.0.0.1")
        codes = [(await send(port, path=f"/rl{i}"))[0] for i in range(10)]
        assert 429 in codes
        assert codes.count(200) <= 6
        assert lb.throttled >= 1

    async def test_concurrency_cap_returns_503(self, stack):
        port, lb = stack[0], stack[2]
        lb.guard.max_inflight = 2
        results = await asyncio.gather(*(send(port, path=f"/cap{i}") for i in range(8)))
        assert 503 in [r[0] for r in results]
        assert lb.guard.rejected >= 1
        lb.guard.max_inflight = 50


class TestObservability:
    async def test_stats_endpoint_reports_every_layer(self, stack):
        port, lb = stack[0], stack[2]
        await send(port, path="/x")
        st, body, _ = await send(port, path="/_lb/stats")
        assert st == 200
        doc = json.loads(body)
        for key in ("cache", "backends", "connection_pool", "algorithm",
                    "rate_limit", "requests_served", "inflight"):
            assert key in doc, f"{key} is missing from /_lb/stats"
        assert len(doc["backends"]) == 3
        assert doc["algorithm"] == "least_latency"

    async def test_health_endpoint_reflects_backends(self, stack):
        port = stack[0]
        st, _, _ = await send(port, path="/_lb/health")
        assert st == 200
        for b in stack[1]:
            b.healthy = False
        st, _, _ = await send(port, path="/_lb/health")
        assert st == 503
        for b in stack[1]:
            b.healthy = True
