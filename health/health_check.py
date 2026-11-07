"""Periodic TCP or HTTP probes with failure and recovery thresholds."""
import asyncio
import logging
import time

log = logging.getLogger("health")


class HealthChecker:
    def __init__(self, backends, interval=1.0, timeout=1.0, fail_threshold=3,
                 recover_after_successes=2, probe_path=None):
        self.backends = backends
        self.interval = float(interval)
        self.timeout = float(timeout)
        self.fail_threshold = max(1, int(fail_threshold))
        self.recover_after_successes = max(1, int(recover_after_successes))
        self.probe_path = probe_path
        self._fails = {b.name: 0 for b in backends}
        self._oks = {b.name: 0 for b in backends}
        self._running = False
        self.checks = 0
        self.last_run_ms = 0.0

    async def check_one(self, backend):
        t0 = time.monotonic()
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(*backend.address), timeout=self.timeout)
            try:
                if self.probe_path:
                    probe = (f"GET {self.probe_path} HTTP/1.1\r\n"
                             f"Host: health\r\nConnection: close\r\n\r\n").encode()
                    writer.write(probe)
                    await writer.drain()
                    status_line = await asyncio.wait_for(reader.readline(), timeout=self.timeout)
                    if not status_line.startswith(b"HTTP/1.") or b" 2" not in status_line[:12]:
                        raise OSError(f"probe returned {status_line[:16]!r}")
            finally:
                writer.close()
            latency = (time.monotonic() - t0) * 1000
            self._fails[backend.name] = 0
            self._oks[backend.name] = self._oks.get(backend.name, 0) + 1
            # Keep probe timing separate from the request latency used for routing.
            backend.probe_latency_ms = latency
            if backend.breaker:
                backend.breaker.record_success()
            if not backend.healthy and self._oks[backend.name] >= self.recover_after_successes:
                backend.healthy = True
                if backend.breaker:
                    backend.breaker.record_success()
                    backend.breaker.state = backend.breaker.CLOSED
                log.info(f"{backend.name} RECOVERED after "
                         f"{self._oks[backend.name]} probe success(es), "
                         f"latency={latency:.1f}ms")
            else:
                log.debug(f"{backend.name} ok, latency={latency:.1f}ms")
        except (OSError, asyncio.TimeoutError) as exc:
            self._oks[backend.name] = 0
            self._fails[backend.name] = self._fails.get(backend.name, 0) + 1
            if backend.breaker:
                backend.breaker.record_failure()
            if backend.healthy and self._fails[backend.name] >= self.fail_threshold:
                backend.healthy = False
                log.warning(f"{backend.name} marked UNHEALTHY after "
                            f"{self._fails[backend.name]} consecutive probe failures "
                            f"({exc.__class__.__name__})")

    async def run_forever(self):
        self._running = True
        while self._running:
            t0 = time.monotonic()
            try:
                await asyncio.gather(*(self.check_one(b) for b in self.backends))
            except Exception:
                # Keep probing after errors so failure detection and recovery continue.
                log.exception("health probe round failed")
            self.checks += 1
            self.last_run_ms = (time.monotonic() - t0) * 1000
            await asyncio.sleep(self.interval)

    def stop(self):
        self._running = False

    def snapshot(self):
        return {"interval_s": self.interval, "fail_threshold": self.fail_threshold,
                "probe_path": self.probe_path,
                "recover_after_successes": self.recover_after_successes,
                "rounds": self.checks, "last_round_ms": round(self.last_run_ms, 2),
                "consecutive_failures": dict(self._fails)}
