"""Classify SQL and route queries to PostgreSQL primary and replica pools."""
import logging
import re
import time
from enum import Enum
from typing import List, Optional

try:
    import asyncpg
except ImportError:  # L4/L7 proxying does not require database support.
    asyncpg = None

log = logging.getLogger("db_router")

_COMMENT = re.compile(r"(--[^\n]*$)|(/\*.*?\*/)", re.MULTILINE | re.DOTALL)

WRITE_START = re.compile(
    r"^\s*(INSERT|UPDATE|DELETE|MERGE|TRUNCATE|ALTER|CREATE|DROP|REPLACE|"
    r"GRANT|REVOKE|LOCK|VACUUM|ANALYZE|REFRESH|REINDEX|CLUSTER|COPY|CALL|"
    r"DO|SET|RESET|BEGIN|START|COMMIT|ROLLBACK|SAVEPOINT|RELEASE|PREPARE|"
    r"DEALLOCATE|DISCARD|LISTEN|UNLISTEN|LOAD|COMMENT|SECURITY)\b",
    re.IGNORECASE,
)
CTE_WRITE = re.compile(r"^\s*WITH\b.*?\b(INSERT|UPDATE|DELETE|MERGE)\b",
                       re.IGNORECASE | re.DOTALL)
FOR_LOCK = re.compile(r"\bFOR\s+(NO\s+KEY\s+UPDATE|KEY\s+SHARE|UPDATE|SHARE)\b", re.IGNORECASE)
RETURNING_INTO_TEMP = re.compile(r"\bSELECT\b.*\bINTO\b", re.IGNORECASE)

HEAVY_READ = re.compile(
    r"\b(GROUP\s+BY|HAVING|DISTINCT|JOIN|UNION|EXISTS\s*\(|"
    r"OVER\s*\(|WINDOW|ARRAY_AGG|STRING_AGG|"
    r"COUNT\s*\(|SUM\s*\(|AVG\s*\(|MIN\s*\(|MAX\s*\()"
    r"|ORDER\s+BY\s+.+\bLIMIT\s+\d{4,}",
    re.IGNORECASE | re.DOTALL,
)


class QueryClass(Enum):
    WRITE = "write"
    LIGHT_READ = "light_read"
    HEAVY_READ = "heavy_read"


class QueryClassifier:
    @staticmethod
    def normalize(sql: str) -> str:
        return _COMMENT.sub(" ", sql).strip().rstrip(";").strip()

    @staticmethod
    def classify(sql: str) -> QueryClass:
        s = QueryClassifier.normalize(sql)
        if WRITE_START.match(s) or CTE_WRITE.match(s) or FOR_LOCK.search(s) \
                or RETURNING_INTO_TEMP.search(s):
            return QueryClass.WRITE
        if HEAVY_READ.search(s):
            return QueryClass.HEAVY_READ
        return QueryClass.LIGHT_READ


class DBRouter:
    """Route writes to primary and reads to replicas with per-identity write pinning."""

    LAG_TOLERANCE_BYTES = 8 * 1024 * 1024
    LAG_REFRESH_SECONDS = 1.0
    RYW_WINDOW_SECONDS = 2.0
    RYW_MAX_TRACKED = 10_000

    def __init__(self, primary_dsn: str, replica_dsns: Optional[List[str]] = None,
                 report_replica_dsn: Optional[str] = None):
        if asyncpg is None:
            raise RuntimeError("asyncpg is not installed; pip install asyncpg")
        self.primary_dsn = primary_dsn
        self.replica_dsns = [d for d in (replica_dsns or []) if d]
        self.report_replica_dsn = report_replica_dsn or (self.replica_dsns[0]
                                                        if self.replica_dsns else None)
        self.primary_pool: Optional["asyncpg.Pool"] = None
        self.replica_pools: List["asyncpg.Pool"] = []
        self.report_pool: Optional["asyncpg.Pool"] = None
        self._rr_idx = 0
        # Pin only the writer's reads so other clients can continue using replicas.
        self._last_write: dict = {}
        self._lag_ok = {}
        self._lag_bytes = {}
        self._lag_refreshed_at = 0.0
        self._lag_refreshing = False
        self.counts = {"write": 0, "light_read": 0, "heavy_read": 0,
                       "ryw_pinned_to_primary": 0, "replica_skipped_lag": 0}

    async def init(self):
        self.primary_pool = await asyncpg.create_pool(self.primary_dsn, min_size=1, max_size=10)
        self.replica_pools = [await asyncpg.create_pool(d, min_size=1, max_size=10)
                              for d in self.replica_dsns]
        if self.report_replica_dsn and self.report_replica_dsn not in self.replica_dsns:
            self.report_pool = await asyncpg.create_pool(self.report_replica_dsn,
                                                         min_size=1, max_size=5)
        elif self.replica_pools:
            self.report_pool = self.replica_pools[0]
        log.info(f"DBRouter connected: primary + {len(self.replica_pools)} replica(s)"
                 + (" + report replica" if self.report_pool else ""))

    def _next_replica_pool(self):
        """Select a replica not excluded by lag checks, or return None."""
        if not self.replica_pools:
            return None
        for _ in range(len(self.replica_pools)):
            pool = self.replica_pools[self._rr_idx % len(self.replica_pools)]
            self._rr_idx += 1
            if self._lag_ok.get(id(pool), True):
                return pool
            self.counts["replica_skipped_lag"] += 1
        return None

    async def refresh_lag(self):
        """Measure received-versus-replayed WAL bytes for each read replica."""
        self._lag_refreshing = True
        try:
            for pool in self.replica_pools:
                try:
                    async with pool.acquire() as conn:
                        lag = await conn.fetchval(
                            "SELECT COALESCE(pg_wal_lsn_diff("
                            "  pg_last_wal_receive_lsn(), pg_last_wal_replay_lsn()), 0)")
                    self._lag_ok[id(pool)] = float(lag or 0) <= self.LAG_TOLERANCE_BYTES
                    self._lag_bytes[id(pool)] = float(lag or 0)
                except Exception as exc:
                    log.warning(f"lag probe failed: {exc.__class__.__name__}")
                    self._lag_ok[id(pool)] = True
                    self._lag_bytes[id(pool)] = -1.0
            self._lag_refreshed_at = time.monotonic()
        finally:
            self._lag_refreshing = False

    async def _maybe_refresh_lag(self):
        """Refresh replica lag lazily after the refresh interval expires."""
        if (self.replica_pools and not self._lag_refreshing
                and time.monotonic() - self._lag_refreshed_at >= self.LAG_REFRESH_SECONDS):
            await self.refresh_lag()

    def _read_pool(self, qclass: QueryClass):
        if qclass == QueryClass.HEAVY_READ:
            return self.report_pool or self._next_replica_pool() or self.primary_pool
        pool = self._next_replica_pool()
        return pool or self.primary_pool

    def _pinned_to_primary(self, identity: str) -> bool:
        ts = self._last_write.get(identity)
        return ts is not None and time.monotonic() - ts < self.RYW_WINDOW_SECONDS

    async def execute(self, sql: str, *args, identity: str = "anonymous",
                      with_route: bool = False):
        """Execute routed SQL, optionally returning (result, actual target)."""
        qclass = QueryClassifier.classify(sql)
        self.counts[qclass.value] += 1

        if qclass == QueryClass.WRITE:
            log.info("query_class=write -> PRIMARY")
            normalized = QueryClassifier.normalize(sql)
            fetch_rows = ("RETURNING" in normalized.upper()
                          or (re.match(r"^(SELECT|WITH)\b", normalized, re.IGNORECASE)
                              and FOR_LOCK.search(normalized)))
            if fetch_rows:
                result = await self.primary_pool.fetch(sql, *args)
            else:
                result = await self.primary_pool.execute(sql, *args)
            if len(self._last_write) >= self.RYW_MAX_TRACKED:
                oldest = min(self._last_write, key=self._last_write.get)
                self._last_write.pop(oldest)
            self._last_write[identity] = time.monotonic()
            return (result, "primary") if with_route else result

        await self._maybe_refresh_lag()

        if self._pinned_to_primary(identity):
            self.counts["ryw_pinned_to_primary"] += 1
            log.info(f"query_class={qclass.value} -> PRIMARY (read-your-own-writes window)")
            result = await self.primary_pool.fetch(sql, *args)
            return (result, "primary") if with_route else result

        pool = self._read_pool(qclass)
        if pool is self.primary_pool:
            target = "primary"
        elif qclass == QueryClass.HEAVY_READ and pool is self.report_pool:
            target = "report-replica"
        else:
            target = "replica"
        log.info(f"query_class={qclass.value} -> {target.upper()}")
        result = await pool.fetch(sql, *args)
        return (result, target) if with_route else result

    async def fetchval(self, sql: str, *args, identity: str = "anonymous"):
        qclass = QueryClassifier.classify(sql)
        if qclass != QueryClass.WRITE:
            await self._maybe_refresh_lag()
        pool = self.primary_pool if (qclass == QueryClass.WRITE
                                     or self._pinned_to_primary(identity)) \
            else self._read_pool(qclass)
        return await pool.fetchval(sql, *args)

    def snapshot(self) -> dict:
        return {
            "connected": bool(self.primary_pool),
            "replicas": len(self.replica_pools),
            "report_replica": bool(self.report_pool),
            "routing_counts": dict(self.counts),
            "replica_lag_bytes": {f"replica{i}": v
                                  for i, v in enumerate(self._lag_bytes.values())},
            "ryw_window_seconds": self.RYW_WINDOW_SECONDS,
            "ryw_tracked_identities": len(self._last_write),
            "lag_tolerance_bytes": self.LAG_TOLERANCE_BYTES,
        }

    async def close(self):
        if self.primary_pool:
            await self.primary_pool.close()
        for p in self.replica_pools:
            await p.close()
        if self.report_pool and self.report_pool not in self.replica_pools:
            await self.report_pool.close()
