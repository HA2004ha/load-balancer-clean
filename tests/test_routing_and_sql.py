import pytest

from core.balancer import Backend, LoadBalancer, NoHealthyBackend
from routing.db_router import QueryClassifier, QueryClass


def mk(*specs, **kw):
    bs = [Backend(h, p) for h, p in specs]
    lb = LoadBalancer(bs, listen_port=1, **kw)
    return lb, bs


class TestRouting:
    def test_round_robin_alternates(self):
        lb, bs = mk(("h", 1), ("h", 2))
        assert [lb.pick_backend().port for _ in range(4)] == [1, 2, 1, 2]

    def test_least_latency_avoids_slow_node(self):
        lb, (fast, slow) = mk(("h", 1), ("h", 2))
        fast.latency_ms, slow.latency_ms = 5.0, 500.0
        assert all(lb.pick_backend_dynamic().port == 1 for _ in range(10))

    def test_concurrency_can_outweigh_latency(self):

        lb, (busy, idle) = mk(("h", 1), ("h", 2))
        busy.latency_ms, busy.active_conns = 10.0, 20
        idle.latency_ms, idle.active_conns = 30.0, 0
        assert lb.pick_backend_dynamic().port == 2

    def test_unmeasured_node_gets_warmup_traffic(self):
        lb, (known, fresh) = mk(("h", 1), ("h", 2))
        known.latency_ms = 1.0
        assert lb.pick_backend_dynamic().port == 2

    def test_unhealthy_and_open_circuit_are_skipped(self):
        lb, (a, b) = mk(("h", 1), ("h", 2))
        a.healthy = False
        b.breaker.record_failure()
        b.breaker.record_failure()
        b.breaker.record_failure()
        with pytest.raises(NoHealthyBackend):
            lb.pick_backend_dynamic()

    def test_all_backends_raise_not_silently_none(self):
        lb, bs = mk(("h", 1))
        bs[0].healthy = False
        with pytest.raises(NoHealthyBackend):
            lb.pick_backend()

    def test_p2c_spreads_load_when_nodes_are_equal(self):

        lb, bs = mk(("h", 1), ("h", 2), ("h", 3), algorithm="p2c")
        for b in bs:
            b.latency_ms = 1.0
        seen = {lb.pick_backend_dynamic().port for _ in range(200)}
        assert seen == {1, 2, 3}

    def test_least_latency_starves_equal_nodes(self):

        lb, bs = mk(("h", 1), ("h", 2), ("h", 3), algorithm="least_latency")
        for b in bs:
            b.latency_ms = 1.0
        seen = {lb.pick_backend_dynamic().port for _ in range(200)}
        assert len(seen) == 1

    def test_weight_breaks_tie_in_favour_of_bigger_node(self):
        lb, (small, big) = mk(("h", 1), ("h", 2))
        small.latency_ms = big.latency_ms = 10.0
        big.weight = 4
        assert lb.pick_backend_dynamic().port == 2

    def test_choose_honours_the_configured_algorithm(self):

        lb, bs = mk(("h", 1), ("h", 2), algorithm="round_robin")
        for b in bs:
            b.latency_ms = 1.0
        lb.backends[0].latency_ms = 500.0
        assert [lb.choose().port for _ in range(4)] == [1, 2, 1, 2]

    def test_choose_dispatches_p2c_and_least_latency(self):
        lb, bs = mk(("h", 1), ("h", 2), ("h", 3), algorithm="p2c")
        assert lb.choose().port in {1, 2, 3}
        lb2, b2 = mk(("h", 1), ("h", 2), algorithm="least_latency")
        b2[0].latency_ms, b2[1].latency_ms = 50.0, 5.0
        assert lb2.choose().port == 2


class TestSQLClassifier:
    @pytest.mark.parametrize("sql,expected", [
        ("INSERT INTO t VALUES (1)", QueryClass.WRITE),
        ("  update t set a=1", QueryClass.WRITE),
        ("DELETE FROM t", QueryClass.WRITE),
        ("CREATE INDEX i ON t(a)", QueryClass.WRITE),
        ("ALTER TABLE t ADD COLUMN c int", QueryClass.WRITE),
        ("TRUNCATE t", QueryClass.WRITE),
        ("SELECT * FROM t WHERE id=1", QueryClass.LIGHT_READ),
        ("SELECT a, COUNT(*) FROM t GROUP BY a", QueryClass.HEAVY_READ),
        ("SELECT * FROM a JOIN b ON a.id=b.id", QueryClass.HEAVY_READ),
        ("SELECT DISTINCT a FROM t", QueryClass.HEAVY_READ),
    ])
    def test_basic(self, sql, expected):
        assert QueryClassifier.classify(sql) is expected

    @pytest.mark.parametrize("sql", [

        "WITH c AS (INSERT INTO t(a) VALUES (1) RETURNING *) SELECT * FROM c",
        "SELECT * FROM t WHERE id=1 FOR UPDATE",
        "SELECT * FROM t FOR SHARE",
        "SELECT * FROM t FOR NO KEY UPDATE",
        "SELECT * FROM t FOR KEY SHARE",
        "SELECT id INTO TEMP TABLE tmp FROM t",
    ])
    def test_writes_must_not_go_to_replica(self, sql):
        assert QueryClassifier.classify(sql) is QueryClass.WRITE

    def test_comments_are_stripped_before_matching(self):
        assert QueryClassifier.classify("-- note\nINSERT INTO t VALUES (1)") is QueryClass.WRITE
        assert QueryClassifier.classify("/* x */ SELECT 1") is QueryClass.LIGHT_READ

    def test_write_inside_comment_is_not_a_write(self):
        assert QueryClassifier.classify("/* INSERT INTO t */ SELECT 1") is QueryClass.LIGHT_READ
