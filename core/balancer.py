"""Asynchronous L4 TCP load balancing with latency-aware routing."""
import asyncio
import itertools
import logging
import os
import random
import time
from dataclasses import dataclass, field
from typing import List

from core.throttle import CircuitBreaker

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("balancer")


class NoHealthyBackend(RuntimeError):
    """No backend is healthy and available through its circuit breaker."""


@dataclass
class Backend:
    host: str
    port: int
    weight: int = 1
    healthy: bool = True
    active_conns: int = 0
    latency_ms: float = 0.0
    probe_latency_ms: float = 0.0
    requests: int = 0
    failures: int = 0
    breaker: CircuitBreaker = field(init=False, repr=False, default=None)

    @property
    def address(self):
        return (self.host, self.port)

    @property
    def name(self):
        return f"{self.host}:{self.port}"

    def configure_breaker(self, fail_threshold=3, cooldown=5.0, probe_successes=2):
        self.breaker = CircuitBreaker(self.name, fail_threshold, cooldown, probe_successes)
        return self

    def observe(self, latency_ms: float, ok: bool):
        """Record request outcomes and update the response-latency EWMA on success."""
        self.requests += 1
        if ok:
            alpha = 0.3
            self.latency_ms = latency_ms if self.latency_ms == 0.0 \
                else (alpha * latency_ms + (1 - alpha) * self.latency_ms)
            if self.breaker:
                self.breaker.record_success()
        else:
            self.failures += 1
            if self.breaker:
                self.breaker.record_failure()

    @property
    def available(self) -> bool:
        if not self.healthy:
            return False
        return self.breaker.available if self.breaker else True

    def acquire(self) -> bool:
        """Claim a request slot, including the single half-open probe slot."""
        if not self.healthy:
            return False
        return self.breaker.acquire() if self.breaker else True

    def snapshot(self) -> dict:
        return {
            "address": self.name,
            "healthy": self.healthy,
            "available": self.available,
            "active_conns": self.active_conns,
            "latency_ms": round(self.latency_ms, 2),
            "probe_latency_ms": round(self.probe_latency_ms, 2),
            "requests": self.requests,
            "failures": self.failures,
            "circuit": self.breaker.snapshot() if self.breaker else None,
        }


class LoadBalancer:
    """Route TCP connections using round-robin, weighted least-latency, or P2C."""

    def __init__(self, backends: List[Backend], listen_host="0.0.0.0", listen_port=8080,
                 fail_threshold=3, cooldown=5.0, probe_successes=2, dynamic=True,
                 algorithm="least_latency"):
        self.backends = backends
        self.listen_host = listen_host
        self.listen_port = listen_port
        self.algorithm = (algorithm or "least_latency").lower()
        if self.algorithm == "round_robin":
            dynamic = False
        self.dynamic = dynamic
        self._cycle = itertools.cycle(self.backends)
        for b in self.backends:
            if b.breaker is None:
                b.configure_breaker(fail_threshold, cooldown, probe_successes)

    @staticmethod
    def score(b: Backend) -> float:
        return b.latency_ms * (1 + b.active_conns) / max(1, b.weight)

    def _candidates(self) -> List[Backend]:
        candidates = [b for b in self.backends if b.available]
        if not candidates:
            raise NoHealthyBackend("No healthy backend available")
        unmeasured = [b for b in candidates if b.latency_ms == 0.0]
        if unmeasured:
            unmeasured.sort(key=lambda b: b.active_conns)
            return unmeasured
        return candidates

    def _healthy(self) -> List[Backend]:
        return [b for b in self.backends if b.healthy]

    def pick_backend(self) -> Backend:
        """Select an available backend in round-robin order."""
        for _ in range(len(self.backends)):
            b = next(self._cycle)
            if b.available and b.acquire():
                return b
        raise NoHealthyBackend("No healthy backend available")

    def _acquire_dynamic(self, candidates: List[Backend]) -> Backend:
        """Pick by score, retrying if a half-open probe slot is already claimed."""
        for b in sorted(candidates, key=self.score):
            if b.acquire():
                return b
        raise NoHealthyBackend("No backend probe slot available")

    def pick_backend_dynamic(self) -> Backend:
        """Select by weighted latency or P2C, prioritizing unmeasured backends."""
        candidates = self._candidates()
        if len(candidates) == 1:
            if candidates[0].acquire():
                return candidates[0]
            raise NoHealthyBackend("No healthy backend available")
        if self.algorithm == "p2c":
            a, b = random.sample(candidates, 2)
            first, second = (a, b) if self.score(a) <= self.score(b) else (b, a)
            if first.acquire():
                return first
            if second.acquire():
                return second
            raise NoHealthyBackend("No backend probe slot available")
        return self._acquire_dynamic(candidates)

    def choose(self) -> Backend:
        if not self.dynamic or self.algorithm == "round_robin":
            return self.pick_backend()
        return self.pick_backend_dynamic()

    def snapshot(self) -> dict:
        return {
            "pid": os.getpid(),
            "algorithm": self.algorithm if self.dynamic else "round_robin",
            "requests_served": sum(b.requests for b in self.backends),
            "backends": [b.snapshot() for b in self.backends],
        }

    async def pipe(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter,
                   ttfb_start: float = None):
        """Forward bytes one way and optionally return time to first byte in milliseconds."""
        ttfb_ms = None
        try:
            while True:
                data = await reader.read(65536)
                if not data:
                    break
                if ttfb_ms is None and ttfb_start is not None:
                    ttfb_ms = (time.monotonic() - ttfb_start) * 1000
                writer.write(data)
                await writer.drain()
        except (ConnectionResetError, BrokenPipeError, asyncio.IncompleteReadError):
            pass
        finally:
            try:
                writer.close()
            except Exception:
                pass
        return ttfb_ms

    async def handle_client(self, client_reader: asyncio.StreamReader,
                            client_writer: asyncio.StreamWriter):
        try:
            backend = self.choose()
        except NoHealthyBackend as exc:
            log.error(str(exc))
            client_writer.close()
            return

        backend.active_conns += 1
        t0 = time.monotonic()
        try:
            try:
                backend_reader, backend_writer = await asyncio.wait_for(
                    asyncio.open_connection(*backend.address), timeout=3.0)
            except (OSError, asyncio.TimeoutError) as exc:
                backend.observe((time.monotonic() - t0) * 1000, ok=False)
                log.warning(f"Backend {backend.address} unreachable "
                            f"({exc.__class__.__name__}); "
                            f"circuit={backend.breaker.state if backend.breaker else 'n/a'}")
                client_writer.close()
                return

            log.info(f"Client {client_writer.get_extra_info('peername')} -> {backend.name}")
            _, ttfb = await asyncio.gather(
                self.pipe(client_reader, backend_writer),
                self.pipe(backend_reader, client_writer, ttfb_start=t0),
            )
            backend.observe(ttfb if ttfb is not None else (time.monotonic() - t0) * 1000,
                            ok=ttfb is not None)
        finally:
            backend.active_conns -= 1

    async def start(self):
        server = await asyncio.start_server(
            self.handle_client, self.listen_host, self.listen_port
        )
        log.info(f"LoadBalancer listening on {self.listen_host}:{self.listen_port}")
        async with server:
            await server.serve_forever()
        return server


if __name__ == "__main__":
    from config.settings import load_settings
    s = load_settings()
    backends = [Backend(h, p) for h, p in s.backends]
    lb = LoadBalancer(backends, listen_host=s.host, listen_port=s.port,
                      fail_threshold=s.fail_threshold, cooldown=s.cooldown_seconds)
    asyncio.run(lb.start())
