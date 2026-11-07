"""Asynchronous HTTP proxy with caching, throttling, and connection reuse."""
import asyncio
import http
import json
import logging
import re
import time
from urllib.parse import urlsplit

from core.balancer import LoadBalancer, Backend, NoHealthyBackend
from core.throttle import RateLimiter, ConcurrencyGuard
from cache.redis_cache import EdgeCache

log = logging.getLogger("http_proxy")

MAX_HEADER_BYTES = 64 * 1024
MAX_BODY_BYTES = 8 * 1024 * 1024
_IDEMPOTENT = ("GET", "HEAD", "OPTIONS")
_STATUS_LINE = re.compile(rb"^HTTP/1\.[01] [1-5][0-9]{2}(?: [^\r\n]*)?\r\n")
_HEADER_NAME = re.compile(rb"[!#$%&'*+.^_`|~0-9A-Za-z-]+")
_HOP_HEADERS = {"connection", "proxy-connection", "keep-alive", "te", "trailer",
                "transfer-encoding", "upgrade", "proxy-authenticate", "proxy-authorization"}


class HttpError(Exception):
    def __init__(self, status: int, reason: str = "", retry_after: float = 0.0):
        super().__init__(reason or http.HTTPStatus(status).phrase)
        self.status = status
        self.reason = reason or http.HTTPStatus(status).phrase
        self.retry_after = retry_after


async def _read_headers(reader: asyncio.StreamReader, status=400):
    """Read only the header block, leaving body and pipelined bytes buffered."""
    try:
        block = await reader.readuntil(b"\r\n\r\n")
    except asyncio.LimitOverrunError:
        raise HttpError(502 if status == 502 else 431, "Header block too large")
    except asyncio.IncompleteReadError as exc:
        if not exc.partial:
            return None
        raise HttpError(status, "Truncated headers")
    if len(block) > MAX_HEADER_BYTES:
        raise HttpError(502 if status == 502 else 431, "Header block too large")
    return block


def _parse_headers(block: bytes, status=400):
    lines = block.split(b"\r\n\r\n", 1)[0].split(b"\r\n")
    headers = {}
    for line in lines[1:]:
        k, sep, v = line.partition(b":")
        if not sep or not _HEADER_NAME.fullmatch(k) or any(
                c < 32 and c != 9 or c == 127 for c in v):
            raise HttpError(status, "Malformed header")
        name = k.lower().decode("ascii")
        value = v.strip(b" \t").decode("latin-1")
        if name in headers:
            if name in ("content-length", "transfer-encoding"):
                raise HttpError(status, "Duplicate framing header")
            # In particular, retain every Connection token for hop-by-hop removal.
            headers[name] += ", " + value
        else:
            headers[name] = value
    return headers


def _framing(headers, status=400):
    """Validate framing before reading anything from the body."""
    transfer = headers.get("transfer-encoding")
    length = headers.get("content-length")
    if transfer is not None:
        if length is not None or transfer.lower() != "chunked":
            raise HttpError(status, "Ambiguous or unsupported transfer encoding")
        return True, None
    if length is not None:
        if not re.fullmatch(r"[0-9]+", length):
            raise HttpError(status, "Invalid Content-Length")
        try:
            length = int(length)
        except ValueError:
            raise HttpError(status, "Invalid Content-Length")
    return False, length


async def _read_exact(reader, size, status):
    try:
        return await reader.readexactly(size)
    except asyncio.IncompleteReadError:
        raise HttpError(status, "Truncated body")


def _check_body_size(size, status):
    if size > MAX_BODY_BYTES:
        raise HttpError(502 if status == 502 else 413, "Body too large")


async def read_request(reader: asyncio.StreamReader):
    """Read request metadata, raw headers, and body, or return None at clean EOF."""
    block = await _read_headers(reader)
    if block is None:
        return None
    first_line = block.split(b"\r\n", 1)[0].decode("latin-1")
    try:
        method, path, version = first_line.split(" ")
    except ValueError:
        raise HttpError(400, "Malformed request line")
    if not _HEADER_NAME.fullmatch(method.encode("latin-1")) or not path or any(
            ord(c) <= 32 or ord(c) == 127 for c in path):
        raise HttpError(400, "Malformed request line")
    if version not in ("HTTP/1.0", "HTTP/1.1"):
        raise HttpError(505, "HTTP Version Not Supported")
    if method.upper() == "CONNECT":
        raise HttpError(501, "CONNECT tunnels are not supported")

    headers = _parse_headers(block)
    if _connection_tokens(headers) & {"host", "authorization", "cookie", "x-api-key",
                                      "accept-encoding", "accept-language", "x-client-id"}:
        raise HttpError(400, "Connection cannot remove identity or representation headers")
    if "upgrade" in headers or "upgrade" in _connection_tokens(headers):
        raise HttpError(400, "Protocol upgrades are not supported")
    chunked, length = _framing(headers)
    if chunked:
        if version == "HTTP/1.0":
            raise HttpError(400, "HTTP/1.0 does not support chunked encoding")
        body = await _read_chunked(reader)
    else:
        _check_body_size(length or 0, 400)
        body = await _read_exact(reader, length or 0, 400)
    return first_line, method.upper(), path, version, headers, block, body


async def _read_chunk_line(reader, status):
    try:
        line = await reader.readuntil(b"\r\n")
    except asyncio.LimitOverrunError:
        raise HttpError(502 if status == 502 else 431, "Chunk metadata too large")
    except asyncio.IncompleteReadError:
        raise HttpError(status, "Truncated chunk metadata")
    if len(line) > MAX_HEADER_BYTES:
        raise HttpError(502 if status == 502 else 431, "Chunk metadata too large")
    return line


async def _read_chunked(reader: asyncio.StreamReader, status=400) -> bytes:
    """Decode bounded chunks and consume (but do not forward) their trailers."""
    out = bytearray()
    while True:
        line = await _read_chunk_line(reader, status)
        size_text = line[:-2].split(b";", 1)[0]
        if not re.fullmatch(rb"[0-9a-fA-F]+", size_text):
            raise HttpError(status, "Invalid chunk size")
        size = int(size_text, 16)
        _check_body_size(len(out) + size, status)
        if size == 0:
            trailer_bytes = 0
            while True:
                line = await _read_chunk_line(reader, status)
                trailer_bytes += len(line)
                if trailer_bytes > MAX_HEADER_BYTES:
                    raise HttpError(502 if status == 502 else 431, "Trailers too large")
                if line == b"\r\n":
                    return bytes(out)
                trailer = _parse_headers(b"TRAILERS\r\n" + line + b"\r\n", status)
                if set(trailer) & {"content-length", "transfer-encoding", "host", "connection"}:
                    raise HttpError(status, "Forbidden framing trailer")
        out.extend(await _read_exact(reader, size, status))
        if await _read_exact(reader, 2, status) != b"\r\n":
            raise HttpError(status, "Invalid chunk terminator")


def _response_framing(block, length=None):
    """Remove consumed transfer framing; retain representation length for HEAD/304."""
    lines = block[:-4].split(b"\r\n")
    removed = {b"transfer-encoding", b"trailer"}
    if length is not None:
        removed.add(b"content-length")
    kept = [line for line in lines[1:] if line.partition(b":")[0].lower() not in removed]
    if length is not None:
        kept.append(f"Content-Length: {length}".encode("ascii"))
    return b"\r\n".join(lines[:1] + kept) + b"\r\n\r\n"


async def read_response(reader: asyncio.StreamReader, method="GET"):
    """Read a final upstream response without consuming the next response."""
    for _ in range(16):
        block = await _read_headers(reader, 502)
        if not block or not _STATUS_LINE.match(block):
            raise HttpError(502, "Bad Gateway (malformed upstream response)")
        headers = _parse_headers(block, 502)
        status = int(block.split(b" ", 2)[1])
        chunked, length = _framing(headers, 502)
        if status == 101 or "upgrade" in headers or "upgrade" in _connection_tokens(headers):
            raise HttpError(502, "Upstream protocol upgrades are not supported")
        if chunked and block.startswith(b"HTTP/1.0"):
            raise HttpError(502, "HTTP/1.0 does not support chunked encoding")
        if status >= 200:
            break
    else:
        raise HttpError(502, "Too many interim responses")

    if _wants_close(headers, block.split(b" ", 1)[0].decode("ascii")):
        # HTTP/1.0 closes by default, including when a length is supplied.
        block = normalize_connection(block, False)
    if method.upper() == "HEAD" or status in (204, 304):
        return _response_framing(block)
    if chunked:
        body = await _read_chunked(reader, 502)
        return _response_framing(block, len(body)) + body
    if length is not None:
        _check_body_size(length, 502)
        return block + await _read_exact(reader, length, 502)

    # EOF framing must become explicit before downstream keep-alive is enabled.
    body = bytearray()
    while True:
        chunk = await reader.read(min(65536, MAX_BODY_BYTES - len(body) + 1))
        if not chunk:
            break
        body.extend(chunk)
        _check_body_size(len(body), 502)
    return _response_framing(block, len(body)) + bytes(body)


class BackendPool:
    """Reuse idle TCP connections to backends until they expire or close."""

    def __init__(self, max_idle_per_backend=16, idle_timeout=15.0):
        self.max_idle = max_idle_per_backend
        self.idle_timeout = idle_timeout
        self._idle = {}
        self.created = 0
        self.reused = 0

    def _q(self, backend: Backend):
        return self._idle.setdefault(backend.name, [])

    async def acquire(self, backend: Backend):
        q = self._q(backend)
        while q:
            reader, writer, ts = q.pop()
            if time.monotonic() - ts > self.idle_timeout or reader.at_eof() \
                    or writer.transport.is_closing():
                _close(writer)
                continue
            self.reused += 1
            return reader, writer
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(*backend.address), timeout=3.0)
        except (OSError, asyncio.TimeoutError) as exc:
            raise HttpError(502, f"upstream connect failed: {exc.__class__.__name__}")
        self.created += 1
        return reader, writer

    def release(self, backend: Backend, reader, writer):
        if reader.at_eof() or writer.transport.is_closing():
            _close(writer)
            return
        q = self._q(backend)
        if len(q) >= self.max_idle:
            _close(writer)
            return
        q.append((reader, writer, time.monotonic()))

    def drop(self, writer):
        _close(writer)

    async def close(self):
        for q in self._idle.values():
            while q:
                _close(q.pop()[1])

    def stats(self):
        return {"connections_created": self.created, "connections_reused": self.reused,
                "idle": sum(len(q) for q in self._idle.values())}


def _close(writer):
    try:
        writer.close()
    except Exception:
        pass


def build_response(status: int, reason: str, body: bytes = b"",
                   extra_headers=None, keep_alive=False) -> bytes:
    head = f"HTTP/1.1 {status} {reason}\r\n".encode()
    headers = {"Content-Type": "text/plain; charset=utf-8",
               "Content-Length": str(len(body)),
               "Connection": "keep-alive" if keep_alive else "close"}
    headers.update(extra_headers or {})
    for k, v in headers.items():
        head += f"{k}: {v}\r\n".encode()
    return head + b"\r\n" + body


class HttpBalancer(LoadBalancer):
    """L7 load balancer with caching, throttling, keep-alive, and circuit breaking."""

    ADMIN_PREFIX = "/_lb/"

    def __init__(self, backends, cache: EdgeCache, pool: BackendPool = None,
                 rate_limiter: RateLimiter = None, guard: ConcurrencyGuard = None,
                 idle_timeout: float = 15.0, max_requests_per_conn: int = 100,
                 aggregate=None, **kw):
        super().__init__(backends, **kw)
        self.cache = cache
        self.pool = pool or BackendPool(idle_timeout=idle_timeout)
        self.rate_limiter = rate_limiter or RateLimiter()
        self.guard = guard or ConcurrencyGuard()
        self.idle_timeout = idle_timeout
        self.max_requests_per_conn = max_requests_per_conn
        self.started = time.monotonic()
        self.served = 0
        self.upstream_errors = 0
        self.throttled = 0
        self.invalidations = 0
        self.aggregate = aggregate

    async def handle_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        peer = writer.get_extra_info("peername")
        key = peer[0] if peer else "unknown"
        requests_served = 0
        keep_alive = True
        try:
            while keep_alive:
                try:
                    req = await asyncio.wait_for(read_request(reader), timeout=self.idle_timeout)
                except asyncio.TimeoutError:
                    break
                except HttpError as exc:
                    writer.write(build_response(exc.status, exc.reason, exc.reason.encode(),
                                                keep_alive=False))
                    await writer.drain()
                    break
                if req is None:
                    break

                _, method, path, version, headers, _, body = req
                requests_served += 1
                self.served += 1
                keep_alive = not _wants_close(headers, version)
                # Signal Connection: close on the final response before closing.
                if requests_served >= self.max_requests_per_conn:
                    keep_alive = False

                try:
                    response = await self._process(key, method, path, headers, body)
                except HttpError as exc:
                    if exc.status >= 500:
                        self.upstream_errors += 1
                    response = build_response(
                        exc.status, exc.reason, f"{exc.status} {exc.reason}\n".encode(),
                        extra_headers={"Retry-After": str(int(exc.retry_after) + 1)}
                        if exc.retry_after else None,
                        keep_alive=keep_alive)

                writer.write(normalize_connection(response, keep_alive))
                await writer.drain()
        except (ConnectionResetError, BrokenPipeError):
            pass
        finally:
            try:
                writer.close()
            except Exception:
                pass

    async def _process(self, key, method, path, headers, body) -> bytes:
        parts = urlsplit(path)
        route = parts.path

        if route.startswith(self.ADMIN_PREFIX):
            return await self._admin(route, headers)

        if not await self.rate_limiter.allow(key):
            self.throttled += 1
            raise HttpError(429, "Too Many Requests", retry_after=self.rate_limiter.retry_after)
        if not self.guard.try_acquire():
            self.throttled += 1
            raise HttpError(503, "Service Unavailable", retry_after=0.2)

        try:
            # Disabling caching must also bypass single-flight request coalescing.
            cacheable = self.cache.enabled and self.cache.is_cacheable(method)
            # Include the query string so distinct query parameters do not share entries.
            cache_key = EdgeCache.make_key(method, path, body, headers) if cacheable else None

            if cacheable:
                async def load():
                    return await self._forward(method, path, headers, body)
                return await self.cache.fetch(cache_key, load)

            response = await self._forward(method, path, headers, body)
            if (self.cache.enabled and method not in _IDEMPOTENT
                    and _STATUS_LINE.match(response)
                    and response[9:10] in (b"2", b"3")):
                self.invalidations += await self.cache.purge_path(route)
            return response
        finally:
            self.guard.release()

    async def _forward(self, method, path, headers, body) -> bytes:
        try:
            backend = self.choose()
        except NoHealthyBackend:
            raise HttpError(503, "No Healthy Backend")

        backend.active_conns += 1
        t0 = time.monotonic()
        try:
            try:
                reader, writer = await self.pool.acquire(backend)
            except HttpError as exc:
                backend.observe((time.monotonic() - t0) * 1000, ok=False)
                raise HttpError(502, exc.reason)

            try:
                writer.write(_rewrite_request(method, path, headers, body))
                await writer.drain()
                response = await asyncio.wait_for(read_response(reader, method), timeout=10.0)
            except (asyncio.TimeoutError, OSError, HttpError) as exc:
                self.pool.drop(writer)
                backend.observe((time.monotonic() - t0) * 1000, ok=False)
                if isinstance(exc, HttpError):
                    raise
                raise HttpError(504, "Gateway Timeout")
            except Exception:
                self.pool.drop(writer)
                backend.observe((time.monotonic() - t0) * 1000, ok=False)
                raise HttpError(502, "Bad Gateway")

            elapsed = (time.monotonic() - t0) * 1000
            backend.observe(elapsed, ok=True)
            if _connection_close(response):
                self.pool.drop(writer)
            else:
                self.pool.release(backend, reader, writer)
            return response
        finally:
            backend.active_conns -= 1

    async def _admin(self, route: str, headers: dict) -> bytes:
        payload = await self.aggregate() if self.aggregate else self.snapshot()
        if route == f"{self.ADMIN_PREFIX}health":
            healthy = any(b.available for b in self.backends)
            return build_response(200 if healthy else 503,
                                  "OK" if healthy else "Service Unavailable",
                                  b"" if healthy else b"no healthy backend\n")
        body = json.dumps(payload, indent=2, ensure_ascii=False).encode()
        return build_response(200, "OK", body, {"Content-Type": "application/json"})

    def snapshot(self) -> dict:
        total = sum(b.requests for b in self.backends)
        return {
            "uptime_seconds": round(time.monotonic() - self.started, 1),
            "requests_served": self.served,
            "upstream_errors": self.upstream_errors,
            "throttled": self.throttled,
            "rate_limit": self.rate_limiter.snapshot(),
            "inflight": self.guard.inflight,
            "max_inflight": self.guard.max_inflight,
            "algorithm": self.algorithm if self.dynamic else "round_robin",
            "cache": self.cache.stats(),
            "invalidations": self.invalidations,
            "connection_pool": self.pool.stats(),
            "total_requests": total,
            "backends": [b.snapshot() for b in self.backends],
        }

    async def aclose(self):
        await self.pool.close()
        await self.cache.close()


def _connection_tokens(headers):
    return {token.strip().lower() for token in headers.get("connection", "").split(",")}


def _wants_close(headers: dict, version: str) -> bool:
    conn = _connection_tokens(headers)
    if "close" in conn:
        return True
    return version.upper() == "HTTP/1.0" and "keep-alive" not in conn


def _connection_close(response: bytes) -> bool:
    head = response.split(b"\r\n\r\n", 1)[0].decode("latin-1").lower()
    return "connection: close" in head


def normalize_connection(response: bytes, keep_alive: bool) -> bytes:
    """Override upstream or cached connection headers with the client's keep-alive policy."""
    head, sep, body = response.partition(b"\r\n\r\n")
    if not sep:
        return response
    lines = head.split(b"\r\n")
    kept = [ln for ln in lines[1:] if not ln.lower().startswith(b"connection:")]
    kept.append(b"Connection: keep-alive" if keep_alive else b"Connection: close")
    return b"\r\n".join(lines[:1] + kept) + sep + body


def _rewrite_request(method, path, headers, body) -> bytes:
    """Rebuild a length-delimited request; forwarded client identity remains untrusted."""
    headers = {k.lower(): v for k, v in headers.items()}
    removed = _HOP_HEADERS | _connection_tokens(headers)
    out = {k: v for k, v in headers.items() if k not in removed}
    out.setdefault("host", "load-balancer")
    out["content-length"] = str(len(body or b""))
    out["connection"] = "keep-alive"
    out.setdefault("x-forwarded-for", "127.0.0.1")
    block = f"{method} {path} HTTP/1.1\r\n".encode()
    for k, v in out.items():
        block += f"{k}: {v}\r\n".encode()
    return block + b"\r\n" + (body or b"")


if __name__ == "__main__":
    import sys, os
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    from config.settings import load_settings
    from core.balancer import Backend

    logging.basicConfig(level=logging.INFO)
    s = load_settings()
    backends = [Backend(h, p) for h, p in s.backends]
    cache = EdgeCache(redis_url=s.redis_url, ttl_seconds=s.cache_ttl, enabled=s.cache_enabled)
    lb = HttpBalancer(backends, cache, listen_host=s.host, listen_port=s.port,
                      fail_threshold=s.fail_threshold, cooldown=s.cooldown_seconds,
                      idle_timeout=s.idle_timeout)
    asyncio.run(lb.start())
