import asyncio
import socket

from core.balancer import Backend
from health.health_check import HealthChecker

OK = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
FAIL = b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"


def alloc_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class FlakyServer:


    def __init__(self, response=FAIL):
        self.response = response
        self.requests = 0
        self.port = alloc_port()
        self.server = None

    async def __aenter__(self):
        self.server = await asyncio.start_server(self._handle, "127.0.0.1", self.port)
        return self

    async def __aexit__(self, *exc):
        self.server.close()
        await self.server.wait_closed()

    async def _handle(self, reader, writer):
        try:
            await reader.readuntil(b"\r\n\r\n")
            self.requests += 1
            writer.write(self.response)
            await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            try:
                writer.close()
            except Exception:
                pass


def make_checker(port, probe_path=None, fail_threshold=2, recover=2):
    b = Backend("127.0.0.1", port).configure_breaker(fail_threshold, 0.1, 1)
    checker = HealthChecker([b], interval=0.05, timeout=1.0,
                            fail_threshold=fail_threshold,
                            recover_after_successes=recover, probe_path=probe_path)
    return b, checker


async def test_tcp_probe_blind_to_application_failure():

    async with FlakyServer(FAIL) as srv:
        b, checker = make_checker(srv.port, probe_path=None)
        for _ in range(5):
            await checker.check_one(b)
        assert b.healthy is True

        assert srv.requests == 0


async def test_http_probe_marks_failing_app_unhealthy():
    async with FlakyServer(FAIL) as srv:
        b, checker = make_checker(srv.port, probe_path="/healthz", fail_threshold=2)
        await checker.check_one(b)
        assert b.healthy is True
        await checker.check_one(b)
        assert b.healthy is False, "HTTP probes must treat 503 as failure"
        assert checker.snapshot()["consecutive_failures"][b.name] >= 2


async def test_failed_probe_does_not_record_latency():
    async with FlakyServer(FAIL) as srv:
        b, checker = make_checker(srv.port, probe_path="/healthz")
        await checker.check_one(b)
        assert b.probe_latency_ms == 0.0


async def test_recovery_needs_consecutive_successes():

    async with FlakyServer(FAIL) as srv:
        b, checker = make_checker(srv.port, probe_path="/healthz",
                                  fail_threshold=2, recover=2)
        for _ in range(3):
            await checker.check_one(b)
        assert b.healthy is False

        srv.response = OK
        await checker.check_one(b)
        assert b.healthy is False, "one success must not recover the backend"
        await checker.check_one(b)
        assert b.healthy is True
        assert b.breaker.state == b.breaker.CLOSED


async def test_probe_latency_is_not_routing_latency():

    async with FlakyServer(OK) as srv:
        b, checker = make_checker(srv.port, probe_path="/healthz")
        b.latency_ms = 42.0
        await checker.check_one(b)
        assert b.probe_latency_ms > 0.0
        assert b.latency_ms == 42.0


async def test_unclaimed_port_trips_the_breaker():

    port = alloc_port()
    b, checker = make_checker(port, probe_path=None, fail_threshold=2)
    assert b.available is True
    for _ in range(2):
        await checker.check_one(b)
    assert b.healthy is False
    assert b.available is False
    snap = checker.snapshot()
    assert snap["consecutive_failures"][b.name] == 2
    assert snap["probe_path"] is None
