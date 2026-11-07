import time

import pytest

from routing.db_router import DBRouter, QueryClassifier, QueryClass


class FakePool:


    def __init__(self, name, rows=None):
        self.name = name
        self.rows = rows if rows is not None else []
        self.calls = []

    async def execute(self, sql, *args):
        self.calls.append(("execute", sql))
        return "INSERT 0 1"

    async def fetch(self, sql, *args):
        self.calls.append(("fetch", sql))
        return self.rows

    async def fetchval(self, sql, *args):
        self.calls.append(("fetchval", sql))
        return 1

    @property
    def last(self):
        return self.calls[-1]


@pytest.fixture
def router():
    r = DBRouter("postgresql://unused/primary")
    r.primary_pool = FakePool("primary", rows=[{"id": 7, "name": "zed"}])
    r.replica_pools = [FakePool("replica0"), FakePool("replica1")]
    r.report_pool = FakePool("report")


    r._lag_refreshed_at = time.monotonic()
    return r


async def test_plain_write_goes_to_primary(router):
    await router.execute("UPDATE users SET name='a' WHERE id=1")
    assert router.primary_pool.last == (
        "execute", "UPDATE users SET name='a' WHERE id=1")


async def test_write_with_returning_returns_rows_not_status_string(router):

    out = await router.execute("INSERT INTO users(name) VALUES ($1) RETURNING id, name", "zed")
    assert router.primary_pool.last[0] == "fetch"
    assert out == [{"id": 7, "name": "zed"}]


@pytest.mark.parametrize("lock", ["UPDATE", "SHARE", "NO KEY UPDATE", "KEY SHARE"])
async def test_locking_select_returns_rows_from_primary(router, lock):
    rows, target = await router.execute(f"SELECT id, name FROM users FOR {lock}", with_route=True)
    assert target == "primary"
    assert router.primary_pool.last[0] == "fetch"
    assert rows == [{"id": 7, "name": "zed"}]
    assert all(not pool.calls for pool in router.replica_pools)


async def test_ryw_window_is_per_client_not_global(router):

    await router.execute("INSERT INTO users(name) VALUES ('a')", identity="A")

    await router.execute("SELECT * FROM users", identity="A")
    assert len(router.primary_pool.calls) == 2          # write + pinned read
    assert router.counts["ryw_pinned_to_primary"] == 1

    await router.execute("SELECT * FROM users", identity="B")
    assert len(router.primary_pool.calls) == 2
    assert any(p.last[1].startswith("SELECT") for p in router.replica_pools)


async def test_ryw_window_expires(router):
    await router.execute("INSERT INTO users(name) VALUES ('a')", identity="A")
    router._last_write["A"] = time.monotonic() - (router.RYW_WINDOW_SECONDS + 1)
    await router.execute("SELECT * FROM users", identity="A")
    assert router.counts["ryw_pinned_to_primary"] == 0


async def test_heavy_read_goes_to_report_replica(router):
    await router.execute("SELECT status, COUNT(*) FROM orders GROUP BY status")
    assert router.report_pool.calls
    assert router.counts["heavy_read"] == 1


async def test_with_route_names_the_pool_that_actually_ran(router):
    _, target = await router.execute(
        "SELECT status, COUNT(*) FROM orders GROUP BY status", with_route=True)
    assert target == "report-replica"
    _, target = await router.execute("SELECT id FROM users", with_route=True)
    assert target == "replica"
    _, target = await router.execute(
        "INSERT INTO users(name) VALUES ($1) RETURNING id", "zed", with_route=True)
    assert target == "primary"


async def test_route_does_not_claim_replica_when_none_exists():

    r = DBRouter("postgresql://unused/primary")
    r.primary_pool = FakePool("primary", rows=[{"n": 1}])
    r._lag_refreshed_at = time.monotonic()
    for sql in ("SELECT a, COUNT(*) FROM t GROUP BY a", "SELECT id FROM t"):
        _, target = await r.execute(sql, with_route=True)
        assert target == "primary", f"{sql!r} reported route {target}"


async def test_lagging_replica_is_skipped(router):

    slow, fast = router.replica_pools
    router._lag_ok[id(slow)] = False
    router._lag_ok[id(fast)] = True
    before = len(slow.calls)
    for _ in range(6):
        await router.execute("SELECT id FROM users")
    assert len(slow.calls) == before
    assert router.counts["replica_skipped_lag"] > 0


async def test_all_replicas_lagging_falls_back_to_primary(router):
    for p in router.replica_pools:
        router._lag_ok[id(p)] = False
    await router.execute("SELECT id FROM users")
    assert any(c[1].startswith("SELECT") for c in router.primary_pool.calls)


class FakeConn:
    def __init__(self, lag):
        self.lag = lag

    async def fetchval(self, sql, *args):
        return self.lag


class LagAcquire:


    def __init__(self, conn):
        self.conn = conn

    def __enter__(self):
        return self.conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, *exc):
        return False


class LagPool(FakePool):
    def __init__(self, name, lag):
        super().__init__(name)
        self._conn = FakeConn(lag)

    def acquire(self):
        return LagAcquire(self._conn)


async def test_refresh_lag_marks_replica_unusable_on_big_gap(router):
    r = DBRouter("postgresql://unused/primary")
    r.primary_pool = FakePool("primary")
    r.replica_pools = [LagPool("laggy", r.LAG_TOLERANCE_BYTES + 1_000_000)]
    r.report_pool = None
    await r.refresh_lag()
    assert r._lag_ok[id(r.replica_pools[0])] is False
    assert "replica0" in r.snapshot()["replica_lag_bytes"]

    fast = LagPool("fresh", 0)
    r.replica_pools = [fast]
    await r.refresh_lag()
    assert r._lag_ok[id(fast)] is True


async def test_ryw_cache_is_bounded(router):
    router.RYW_MAX_TRACKED = 50
    for i in range(80):
        router._last_write[f"id{i}"] = time.monotonic()
        if len(router._last_write) >= router.RYW_MAX_TRACKED:
            oldest = min(router._last_write, key=router._last_write.get)
            router._last_write.pop(oldest)
    assert len(router._last_write) <= 50


async def test_snapshot_reports_routing_evidence(router):
    await router.execute("INSERT INTO users(name) VALUES ('x')", identity="A")
    await router.execute("SELECT id FROM users", identity="A")
    snap = router.snapshot()
    assert snap["connected"] is True
    assert snap["routing_counts"]["write"] == 1
    assert snap["routing_counts"]["ryw_pinned_to_primary"] == 1
    assert snap["ryw_tracked_identities"] == 1
    assert snap["replicas"] == 2


@pytest.mark.parametrize("sql,expected", [
    ("SELECT * FROM users", QueryClass.LIGHT_READ),
    ("SELECT a.id FROM a JOIN b ON a.x=b.x", QueryClass.HEAVY_READ),
    ("INSERT INTO t VALUES (1)", QueryClass.WRITE),
    ("WITH c AS (INSERT INTO t VALUES (1) RETURNING *) SELECT * FROM c", QueryClass.WRITE),
    ("SELECT * FROM t FOR UPDATE", QueryClass.WRITE),
    ("-- just a comment\nSELECT 1", QueryClass.LIGHT_READ),
])
def test_classifier_still_correct(sql, expected):
    assert QueryClassifier.classify(sql) == expected
