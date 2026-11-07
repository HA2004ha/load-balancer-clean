"""Sample HTTP service with database routing and an in-memory fallback."""
import asyncio
import json
import logging
import os
import sys
import time
from urllib.parse import parse_qs, urlsplit

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

log = logging.getLogger("user_api")


class MemoryStore:
    """Store users in memory when PostgreSQL is unavailable."""

    def __init__(self):
        self.rows = [{"id": 1, "name": "ali"}, {"id": 2, "name": "sara"}]
        self._next = 3

    def add(self, name):
        row = {"id": self._next, "name": name}
        self._next += 1
        self.rows.append(row)
        return row

    def all(self):
        return list(self.rows)


class UserService:
    def __init__(self, tag="A", router=None, delay_ms=0.0):
        self.tag = tag
        self.router = router
        self.delay_ms = float(delay_ms)
        self.memory = MemoryStore()
        self.queries = {"write": 0, "light_read": 0, "heavy_read": 0}

    async def handle(self, reader, writer):
        from core.http_proxy import read_request, build_response
        try:
            while True:
                req = await asyncio.wait_for(read_request(reader), timeout=30)
                if req is None:
                    break
                _, method, path, version, headers, _, body = req
                status, payload = await self.route(method, path, body, headers)
                data = json.dumps(payload, ensure_ascii=False).encode()
                response = build_response(status, "OK" if status < 400 else "Error", data,
                                          {"Content-Type": "application/json"},
                                          keep_alive=not _close(version, headers))
                if method == "HEAD":
                    response = response.split(b"\r\n\r\n", 1)[0] + b"\r\n\r\n"
                writer.write(response)
                await writer.drain()
                if _close(version, headers):
                    break
        except (ConnectionResetError, BrokenPipeError, asyncio.TimeoutError):
            pass
        finally:
            try:
                writer.close()
            except Exception:
                pass

    async def route(self, method, path, body, headers=None):
        headers = headers or {}
        parts = urlsplit(path)
        route = parts.path
        if route == "/healthz":
            return 200, {"ok": True, "backend": self.tag}
        if route == "/api/echo":
            if self.delay_ms:
                await asyncio.sleep(self.delay_ms / 1000)
            return 200, {"backend": self.tag, "path": route, "ts": time.time(),
                         "delay_ms": self.delay_ms}
        if route == "/api/whoami":
            # Vary the response by authorization to exercise cache isolation.
            return 200, {"backend": self.tag,
                         "identity": headers.get("authorization", "anonymous")}
        if route == "/api/slow":
            ms = float(parse_qs(parts.query).get("ms", ["200"])[0])
            await asyncio.sleep(min(ms, 5000) / 1000)
            return 200, {"backend": self.tag, "slept_ms": ms}
        if route == "/api/meta":
            return 200, {"backend": self.tag,
                         "database": "asyncpg" if self.router else "in-memory fallback",
                         "queries": dict(self.queries),
                         "router": self.router.snapshot() if self.router else None}
        if route == "/api/users":
            who = self._identity(headers)
            if method == "POST":
                name = (json.loads(body or b"{}") or {}).get("name", "anon")
                row = await self._create(name, who)
                self.queries["write"] += 1
                return 201, row
            rows = await self._list(who)
            self.queries["light_read"] += 1
            return 200, {"count": len(rows), "served_by": self.tag, "users": rows}
        if route == "/api/reports/summary":
            data = await self._report(self._identity(headers))
            self.queries["heavy_read"] += 1
            return 200, data
        return 404, {"error": "not found", "path": route}

    @staticmethod
    def _identity(headers) -> str:
        """Extract the client identity for read-your-own-writes pinning, not caching."""
        auth = headers.get("authorization") or headers.get("x-client-id")
        return auth[:128] if auth else "anonymous"

    async def _create(self, name, identity="anonymous"):
        if not self.router:
            return self.memory.add(name)
        rows = await self.router.execute(
            "INSERT INTO users(name) VALUES ($1) RETURNING id, name",
            name, identity=identity)
        return dict(rows[0]) if rows else {"name": name}

    async def _list(self, identity="anonymous"):
        if not self.router:
            return self.memory.all()
        rows = await self.router.execute("SELECT id, name FROM users ORDER BY id",
                                         identity=identity)
        return [{"id": r["id"], "name": r["name"]} for r in rows]

    async def _report(self, identity="anonymous"):
        if not self.router:
            return {"engine": "in-memory", "total": len(self.memory.all())}
        rows, target = await self.router.execute(
            "SELECT name, COUNT(*) AS n FROM users GROUP BY name ORDER BY n DESC LIMIT 50",
            identity=identity, with_route=True)
        return {"engine": f"postgres-{target}", "served_by": self.tag,
                "groups": [{"name": r["name"], "n": r["n"]} for r in rows]}


def _close(version, headers):
    return "close" in (headers.get("connection") or "").lower() or version == "HTTP/1.0"


async def build_router():
    primary = os.environ.get("PG_PRIMARY_DSN")
    replicas = [x for x in os.environ.get("PG_REPLICA_DSNS", "").split(",") if x.strip()]
    if not primary:
        return None
    try:
        from routing.db_router import DBRouter
        router = DBRouter(primary, replicas, os.environ.get("PG_REPORT_DSN"))
        await router.init()
        return router
    except Exception as exc:
        log.warning(f"Postgres unavailable ({exc.__class__.__name__}); "
                    f"falling back to in-memory store")
        return None


async def main():
    logging.basicConfig(level=os.environ.get("API_LOG", "INFO"),
                        format="%(asctime)s [api-%(name)s] %(message)s")
    port = int(sys.argv[1]) if len(sys.argv) > 1 else int(os.environ.get("PORT", "9001"))
    tag = sys.argv[2] if len(sys.argv) > 2 else os.environ.get("TAG", "A")
    delay = float(sys.argv[3]) if len(sys.argv) > 3 else float(os.environ.get("DELAY_MS", "0"))
    router = await build_router()
    svc = UserService(tag, router, delay)
    server = await asyncio.start_server(svc.handle, "0.0.0.0", port)
    log.info(f"microservice {tag} on :{port} delay={delay}ms "
             f"(db={'asyncpg' if router else 'in-memory'})")
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
