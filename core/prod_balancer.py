"""Run supervised load-balancer workers with TLS and SO_REUSEPORT."""
import asyncio
import json
import logging
import os
import signal
import socket
import ssl
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.settings import load_settings, Settings
from core.balancer import Backend, LoadBalancer
from core.http_proxy import HttpBalancer
from core.throttle import RateLimiter, ConcurrencyGuard
from cache.redis_cache import EdgeCache
from health.health_check import HealthChecker

log = logging.getLogger("lb")

STATES_NS = "lb:stats:"


def make_reuseport_socket(host, port):
    """Create a nonblocking listener with kernel-managed connection distribution."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
    sock.bind((host, port))
    sock.listen(4096)
    sock.setblocking(False)
    return sock


def make_ssl_context(cert_path, key_path):
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    ctx.set_ciphers("ECDHE+AESGCM:ECDHE+CHACHA20:DHE+AESGCM")
    ctx.load_cert_chain(cert_path, key_path)
    return ctx


def _backends(settings: Settings):
    return [Backend(h, p).configure_breaker(
        settings.fail_threshold, settings.cooldown_seconds,
        settings.recover_after_successes) for h, p in settings.backends]


async def _publish_stats(cache: EdgeCache, balancer, checker, settings: Settings):
    """Publish worker snapshots to Redis for aggregated statistics."""
    import redis.asyncio as aioredis
    try:
        client = aioredis.from_url(settings.redis_url, decode_responses=True,
                                   socket_connect_timeout=1, socket_timeout=1)
    except Exception:
        return
    key = f"{STATES_NS}{os.getpid()}"
    try:
        while True:
            snap = balancer.snapshot()
            snap["pid"] = os.getpid()
            snap["health_check"] = checker.snapshot() if checker else None
            await client.set(key, json.dumps(snap, default=str), ex=10)
            await asyncio.sleep(0.25)
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        log.debug(f"stats publisher stopped: {exc.__class__.__name__}")
    finally:
        try:
            await client.delete(key)
            await client.aclose()
        except Exception:
            pass


async def aggregate_stats(settings: Settings) -> dict:
    import redis.asyncio as aioredis
    workers = []
    try:
        client = aioredis.from_url(settings.redis_url, decode_responses=True,
                                   socket_connect_timeout=1, socket_timeout=1)
        async for key in client.scan_iter(match=f"{STATES_NS}*", count=100):
            raw = await client.get(key)
            if raw:
                workers.append(json.loads(raw))
        await client.aclose()
    except Exception as exc:
        return {"error": f"redis unavailable: {exc.__class__.__name__}", "workers": []}

    def total(field, sub=None):
        return sum((w.get(sub, {}).get(field, 0) if sub else w.get(field, 0)) for w in workers)

    hits, misses = total("hits", "cache"), total("misses", "cache")
    return {
        "workers_live": len(workers),
        "requests_served": total("requests_served"),
        "upstream_errors": total("upstream_errors"),
        "throttled": total("throttled"),
        "invalidations": total("invalidations"),
        "inflight": total("inflight"),
        "algorithm": workers[0].get("algorithm") if workers else None,
        "health_check": next((w.get("health_check") for w in workers
                              if w.get("health_check")), None),
        # This is one worker's limiter snapshot, not an aggregate of local state.
        "rate_limit": workers[0].get("rate_limit") if workers else None,
        "cache": {"enabled": any(w.get("cache", {}).get("enabled", False)
                                 for w in workers),
                  "hits": hits, "misses": misses,
                  "hit_ratio_pct": round(hits / (hits + misses) * 100, 2)
                  if hits + misses else 0.0,
                  "stored": total("stored", "cache"),
                  "coalesced": total("coalesced", "cache"),
                  "redis_errors": total("redis_errors", "cache")},
        "connection_pool": {"created": total("connections_created", "connection_pool"),
                            "reused": total("connections_reused", "connection_pool")},
        "backends": workers[0]["backends"] if workers else [],
        "per_worker": workers,
    }


async def run_worker(worker_id: int, settings: Settings):
    sock = make_reuseport_socket(settings.host, settings.port)
    ssl_ctx = make_ssl_context(settings.tls_cert, settings.tls_key) if settings.tls_enabled else None
    backends = _backends(settings)
    cache = EdgeCache(redis_url=settings.redis_url, ttl_seconds=settings.cache_ttl,
                      enabled=settings.cache_enabled)
    rate_limiter = RateLimiter(redis_client=cache.client,
                               rate_per_second=settings.rate_limit_rps,
                               burst=settings.rate_limit_burst,
                               # Divide fallback limits among worker processes.
                               shards=settings.workers)
    guard = ConcurrencyGuard(settings.max_inflight)

    if settings.mode == "l7":
        balancer = HttpBalancer(backends, cache, pool=None, rate_limiter=rate_limiter,
                                guard=guard, idle_timeout=settings.idle_timeout,
                                aggregate=lambda: aggregate_stats(settings),
                                listen_host=settings.host, listen_port=settings.port,
                                fail_threshold=settings.fail_threshold,
                                cooldown=settings.cooldown_seconds,
                                algorithm=settings.algorithm)
    else:
        balancer = LoadBalancer(backends, listen_host=settings.host,
                                listen_port=settings.port,
                                fail_threshold=settings.fail_threshold,
                                cooldown=settings.cooldown_seconds,
                                algorithm=settings.algorithm)

    checker = HealthChecker(backends, interval=settings.health_interval,
                            timeout=settings.health_timeout,
                            fail_threshold=settings.fail_threshold,
                            recover_after_successes=settings.recover_after_successes,
                            probe_path=settings.health_probe_path or None) \
        if settings.mode == "l7" else None

    server = await asyncio.start_server(balancer.handle_client, sock=sock, ssl=ssl_ctx)
    tls = "TLS" if ssl_ctx else "plain"
    log.info(f"worker[{worker_id}] pid={os.getpid()} {settings.mode.upper()} "
             f"on {settings.host}:{settings.port} ({tls}), "
             f"cache={'on' if settings.cache_enabled else 'off'}, "
             f"rate_limit={settings.rate_limit_rps or 'off'} rps")

    tasks = []
    publisher = asyncio.create_task(_publish_stats(cache, balancer, checker, settings))
    if checker:
        tasks.append(asyncio.create_task(checker.run_forever()))

    try:
        async with server:
            await server.serve_forever()
    finally:
        publisher.cancel()
        for t in tasks:
            t.cancel()
        if checker:
            checker.stop()
        if isinstance(balancer, HttpBalancer):
            await balancer.aclose()
        else:
            await cache.close()


def worker_entrypoint(worker_id: int, settings: Settings):
    logging.basicConfig(level=os.environ.get("LB_LOG", "INFO"),
                        format=f"%(asctime)s [w{worker_id}] %(levelname)s %(message)s")
    try:
        asyncio.run(run_worker(worker_id, settings))
    except KeyboardInterrupt:
        pass


def supervise(settings: Settings):
    """Respawn failed worker processes and terminate workers on shutdown signals."""
    import multiprocessing as mp

    stop = {"flag": False}

    def on_signal(signum, frame):
        stop["flag"] = True
        log.info(f"signal {signum}: shutting down {len(procs)} worker(s)")
        for p in procs:
            if p.is_alive():
                p.terminate()

    procs = []
    for wid in range(settings.workers):
        p = mp.Process(target=worker_entrypoint, args=(wid, settings), name=f"lb-w{wid}")
        p.start()
        procs.append(p)

    print(f"started {settings.workers} worker process(es) on {settings.host}:{settings.port} "
          f"mode={settings.mode} tls={'on' if settings.tls_enabled else 'off'} "
          f"cache={'on' if settings.cache_enabled else 'off'} "
          f"pids={[p.pid for p in procs]}", flush=True)

    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGINT, on_signal)

    next_wid = settings.workers
    try:
        while not stop["flag"]:
            for i, p in enumerate(procs):
                if not p.is_alive() and not stop["flag"]:
                    code = p.exitcode
                    log.warning(f"worker pid={p.pid} died (exit={code}); respawning")
                    new = mp.Process(target=worker_entrypoint,
                                     args=(next_wid, settings), name=f"lb-w{next_wid}")
                    new.start()
                    procs[i] = new
                    next_wid += 1
            import time as _t
            _t.sleep(0.5)
    finally:
        for p in procs:
            p.join(timeout=5)
            if p.is_alive():
                p.kill()


if __name__ == "__main__":
    settings = load_settings(sys.argv[1:])
    if not settings.backends:
        sys.exit("no backends configured (LB_BACKENDS)")
    if (settings.tls_cert or settings.tls_key) and not settings.tls_enabled:
        sys.exit("TLS cert/key not found; provide certificates or explicitly use --no-tls")
    supervise(settings)
