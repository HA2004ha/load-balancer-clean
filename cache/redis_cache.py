"""Redis response caching with identity-aware keys and request coalescing."""
import asyncio
import hashlib
import logging
import re

import redis.asyncio as aioredis

log = logging.getLogger("cache")

_NO_STORE = re.compile(r"\b(no-store|no-cache|private|max-age\s*=\s*0)\b", re.IGNORECASE)
# Partition credentials, origins, and supported representation variants.
_VARY_HEADERS = ("authorization", "cookie", "x-api-key", "host", "accept-encoding", "accept-language")


class EdgeCache:
    # Allow concurrent cache and rate-limiter operations to share the pool.
    MAX_CONNECTIONS = 512

    def __init__(self, redis_url="redis://127.0.0.1:6379/0", ttl_seconds=30,
                 client=None, enabled=True):
        self.enabled = enabled
        self._owned_client = client is None
        self.client = client if client is not None else aioredis.from_url(
            redis_url, decode_responses=False, socket_connect_timeout=1.0,
            socket_timeout=1.0, health_check_interval=0,
            max_connections=self.MAX_CONNECTIONS)
        self.ttl = ttl_seconds
        self.hits = 0
        self.misses = 0
        self.errors = 0
        self.stored = 0
        self.coalesced = 0
        self._inflight = {}

    @staticmethod
    def _safe_path(path: str) -> str:
        """Build a readable path prefix for cache invalidation."""
        base = path.split("?", 1)[0]
        return re.sub(r"[^A-Za-z0-9/._-]", "_", base)[:128]

    @staticmethod
    def make_key(method: str, path: str, body: bytes = b"", headers: dict = None) -> str:
        """Hash method, full path, credentials, and body under a readable path prefix."""
        h = hashlib.sha256()
        h.update(method.upper().encode())
        h.update(b"\n")
        h.update(path.encode())
        h.update(b"\n")
        for name in _VARY_HEADERS:
            val = (headers or {}).get(name)
            if val:
                h.update(f"{name}={val}\n".encode())
        h.update(b"\x00")
        h.update(body or b"")
        return f"lb:cache:{EdgeCache._safe_path(path)}::{h.hexdigest()}"

    async def purge_path(self, path: str) -> int:
        """Invalidate cache keys sharing the sanitized path prefix."""
        return await self.purge_prefix(f"lb:cache:{self._safe_path(path)}")

    @staticmethod
    def is_cacheable(method: str) -> bool:
        return method.upper() in ("GET", "HEAD")

    @staticmethod
    def is_storable(response: bytes) -> bool:
        """Cache only public HTTP 200 responses with supported representation variants."""
        head, _, rest = response.partition(b"\r\n\r\n")
        if not head.startswith(b"HTTP/1.1 200") and not head.startswith(b"HTTP/1.0 200"):
            return False
        for line in head.decode("latin-1").split("\r\n")[1:]:
            name, _, value = line.partition(":")
            name = name.strip().lower()
            if name == "set-cookie":
                return False
            if name == "cache-control" and _NO_STORE.search(value):
                return False
            if name == "vary" and any(v.strip().lower() not in _VARY_HEADERS for v in value.split(",")):
                return False
        return True

    async def get(self, key: str):
        if not self.enabled:
            return None
        try:
            val = await self.client.get(key)
        except Exception as exc:
            self.errors += 1
            log.warning(f"cache GET failed, serving uncached: {exc.__class__.__name__}")
            return None
        if val is not None:
            self.hits += 1
            log.info(f"CACHE HIT {key[:24]}...")
        else:
            self.misses += 1
        return val

    async def set(self, key: str, value: bytes):
        if not self.enabled:
            return
        try:
            await self.client.set(key, value, ex=self.ttl)
            self.stored += 1
        except Exception as exc:
            self.errors += 1
            log.warning(f"cache SET failed (ignored): {exc.__class__.__name__}")

    async def fetch(self, key: str, loader):
        """Coalesce concurrent loads for a key using an async byte-response loader."""
        # Register in-flight work before awaiting Redis so concurrent misses coalesce.
        existing = self._inflight.get(key)
        if existing is not None:
            self.coalesced += 1
            log.info(f"COALESCED {key[:24]}... (waiting on in-flight request)")
            response = await asyncio.shield(existing)
            return response if self.is_storable(response) else await loader()

        fut = asyncio.ensure_future(self._get_or_load(key, loader))
        self._inflight[key] = fut
        try:
            return await asyncio.shield(fut)
        finally:
            self._inflight.pop(key, None)

    async def _get_or_load(self, key: str, loader):
        cached = await self.get(key)
        if cached is not None:
            return cached
        response = await loader()
        if response and self.is_storable(response):
            await self.set(key, response)
        return response

    async def purge_prefix(self, prefix: str) -> int:
        """Delete matching keys and return the number removed."""
        if not self.enabled:
            return 0
        removed = 0
        try:
            async for k in self.client.scan_iter(match=f"{prefix}*", count=200):
                await self.client.delete(k)
                removed += 1
        except Exception as exc:
            self.errors += 1
            log.warning(f"cache purge failed: {exc.__class__.__name__}")
        if removed:
            log.info(f"CACHE PURGE {prefix}* -> {removed} key(s)")
        return removed

    def stats(self) -> dict:
        total = self.hits + self.misses
        return {
            "enabled": self.enabled,
            "hits": self.hits,
            "misses": self.misses,
            "hit_ratio_pct": round(self.hits / total * 100, 2) if total else 0.0,
            "stored": self.stored,
            "coalesced": self.coalesced,
            "redis_errors": self.errors,
        }

    async def ping(self) -> bool:
        try:
            return bool(await self.client.ping())
        except Exception:
            return False

    async def close(self):
        if self._owned_client:
            try:
                await self.client.aclose()
            except Exception:
                pass
