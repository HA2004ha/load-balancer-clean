import json
import os
import socket
import shlex
import ssl
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
HOST = os.environ.get("VERIFY_HOST", "127.0.0.1")
PORT = int(os.environ.get("LB_PORT", os.environ.get("VERIFY_PORT", "8443")))
CTX = ssl._create_unverified_context()

PUBLISH_WAIT = 0.6
RUN_ID = time.time_ns()
results = []


def check(name, ok, detail=""):
    results.append((name, bool(ok), detail))
    print(f"{'PASS' if ok else 'FAIL'}  {name}  {detail}")


def sh(cmd):
    argv = shlex.split(cmd) if isinstance(cmd, str) else cmd
    return subprocess.run(argv, capture_output=True, text=True,
                          cwd=ROOT, check=True).stdout


def get(path, headers=(), method="GET", body=None):
    command = ["curl", "-sk", "--max-time", "20", "-X", method]
    for k, v in headers:
        command.extend(["-H", f"{k}: {v}"])
    if body is not None:
        command.extend(["--data-binary", body])
    separator = "&" if "?" in path else "?"
    target = path if path.startswith("/_lb/") else f"{path}{separator}verify_run={RUN_ID}"
    return sh(command + [f"https://{HOST}:{PORT}{target}"])


def settled_stats():
    time.sleep(PUBLISH_WAIT)
    try:
        return json.loads(get("/_lb/stats"))
    except json.JSONDecodeError:
        return {}


def redis_keys(pattern="lb:cache:*"):
    out = sh(f"docker compose exec -T redis redis-cli --scan --pattern '{pattern}'")
    return [k for k in out.split() if k]


def keepalive_run(n, base_path="/api/whoami"):

    try:
        s = CTX.wrap_socket(socket.create_connection((HOST, PORT), 5))
    except Exception as exc:
        return 0, f"connect:{exc.__class__.__name__}"
    s.settimeout(15)
    served = 0
    try:
        for i in range(n):
            req = (f"GET {base_path}?r={i} HTTP/1.1\r\nhost: verify\r\n"
                   f"connection: keep-alive\r\n\r\n").encode()
            s.sendall(req)
            buf = b""
            while b"\r\n\r\n" not in buf:
                chunk = s.recv(4096)
                if not chunk:
                    return served, "eof-in-head"
                buf += chunk
            head, _, rest = buf.partition(b"\r\n\r\n")
            lines = head.split(b"\r\n")
            length = 0
            for line in lines[1:]:
                if line.lower().startswith(b"content-length:"):
                    length = int(line.split(b":")[1])
            while len(rest) < length:
                chunk = s.recv(4096)
                if not chunk:
                    return served, "eof-in-body"
                rest += chunk
            if served == 0:
                print(f"   first status: {lines[0].decode()}")
            if not lines[0].endswith(b" 200 OK"):
                return served, f"status:{lines[0].decode()}"
            if any(l.lower().startswith(b"connection: close") for l in lines[1:]):
                return served + 1, "closed-at-cap"
            served += 1
    except Exception as exc:
        return served, exc.__class__.__name__
    finally:
        s.close()
    return served, "ok"


_sample_seq = [0]


def meta_samples(n=12):

    samples = []
    for _ in range(n):
        _sample_seq[0] += 1
        try:
            m = json.loads(get(f"/api/meta?sample={_sample_seq[0]}"))
        except json.JSONDecodeError:
            continue
        if m.get("router"):
            samples.append(m)
    return samples


def merged_counts(samples):
    out = {}
    for m in samples:
        for k, v in m["router"].get("routing_counts", {}).items():
            out[k] = max(out.get(k, 0), v)
    return out


def main():
    d = settled_stats()
    if not d.get("backends"):
        sys.exit(f"load balancer not reachable on https://{HOST}:{PORT} — "
                 f"docker compose up -d --build")
    print(f"workers_live={d['workers_live']} backends={len(d['backends'])}\n")


    get("/api/slow?ms=30")
    keys_warm = len(redis_keys("lb:cache:/api/slow*"))
    hits0 = settled_stats()["cache"]["hits"]
    for _ in range(15):
        get("/api/slow?ms=30")
    c = settled_stats()["cache"]
    check("edge_cache_hit_ratio", c["hits"] - hits0 >= 10 and keys_warm >= 1,
          f"delta_hits={c['hits'] - hits0}/15 ratio={c['hit_ratio_pct']}% keys={keys_warm}")

    before = len(redis_keys())
    for token in ("vary-alice", "vary-bob"):
        get("/api/whoami?vary=1", [("Authorization", f"Bearer {token}")])
    after = len(redis_keys())
    check("vary_isolation", after >= before + 2,
          f"cache keys {before} -> {after} for two different identities")

    get("/api/users?vary=0")
    k_pre = len(redis_keys("lb:cache:/api/users*"))
    get("/api/users", method="POST", body='{"name":"inv_user"}')
    k_post = len(redis_keys("lb:cache:/api/users*"))
    inv = settled_stats()["invalidations"]
    check("active_invalidation", k_pre >= 1 and k_post == 0 and inv > 0,
          f"/api/users keys {k_pre} -> {k_post}, invalidations={inv}")


    pool0 = settled_stats()["connection_pool"]
    n, why = keepalive_run(40)
    pool1 = settled_stats()["connection_pool"]
    check("keepalive_40_requests_one_connection", n == 40 and why == "ok",
          f"served={n} reason={why}")
    check("upstream_connection_reuse",
          pool1["reused"] - pool0["reused"] >= n - 8,
          f"reused+{pool1['reused'] - pool0['reused']} created+{pool1['created'] - pool0['created']} "
          f"(without pooling: created=40)")


    n2, why2 = keepalive_run(110)
    check("request_cap_advertises_close", why2 == "closed-at-cap" and n2 <= 100,
          f"served={n2} reason={why2}")


    row = {}
    for _ in range(8):
        try:
            row = json.loads(get("/api/users", method="POST",
                                 headers=[("Content-Type", "application/json")],
                                 body='{"name":"test_user"}'))
            if row.get("id"):
                break
        except json.JSONDecodeError:
            row = {}
    check("db_write_returns_real_row", bool(row.get("id")),
          f"INSERT..RETURNING -> {str(row)[:60]}")

    for _ in range(10):
        get("/api/users?r=read")
        get("/api/reports/summary")
    samples = meta_samples()
    counts = merged_counts(samples)
    engines = {m.get("database") for m in samples}
    check("real_asyncpg_not_memory_fallback", engines == {"asyncpg"}, str(engines))
    check("routing_splits_read_and_write",
          counts.get("write", 0) > 0 and counts.get("light_read", 0) > 0
          and counts.get("heavy_read", 0) > 0,
          f"counts={counts} (from {len(samples)} service samples)")


    heavy_engines = set()
    for i in range(9):
        try:
            heavy_engines.add(json.loads(
                get(f"/api/reports/summary?r={i}",
                    [("Authorization", "Bearer reader-only")])).get("engine"))
        except json.JSONDecodeError:
            pass
    check("heavy_read_on_report_replica", heavy_engines == {"postgres-report-replica"},
          f"engines={sorted(heavy_engines)} (reported by the service)")
    lag = {tuple(sorted((m["router"].get("replica_lag_bytes") or {}).items()))
           for m in samples}
    check("replica_lag_measured", any(len(x) for x in lag), str(list(lag)[:2]))

    for i in range(8):
        get("/api/users", method="POST",
            headers=[("Content-Type", "application/json"), ("Authorization", f"Bearer ryw-{i}")],
            body='{"name":"ryw_user"}')
        get("/api/users?ryw=1", [("Authorization", f"Bearer ryw-{i}")])
    counts2 = merged_counts(meta_samples(12))
    tracked = max((m["router"].get("ryw_tracked_identities", 0) for m in meta_samples(12)),
                  default=0)
    check("read_your_own_writes_pin",
          counts2.get("ryw_pinned_to_primary", 0) >= 1 and tracked >= 1,
          f"pinned={counts2.get('ryw_pinned_to_primary')} tracked_identities={tracked}")


    sh("docker compose stop backend-b")
    try:
        for i in range(25):
            get(f"/api/whoami?r=dead{i}")
        time.sleep(4.0)
        for i in range(15):
            get(f"/api/whoami?r=dead2_{i}")
        victim = {x["address"]: x for x in settled_stats()["backends"]}.get("backend-b:9002", {})
        upstream_err = settled_stats()["upstream_errors"]
        check("circuit_opens_when_backend_dies", victim.get("available") is False,
              f"available={victim.get('available')} circuit={victim.get('circuit')}")

        ok_bodies = sum(1 for i in range(20) if '"backend"' in get(f"/api/whoami?r=while_dead{i}"))
        check("no_traffic_reaches_dead_backend", ok_bodies == 20,
              f"successful responses: {ok_bodies}/20")
    finally:
        sh("docker compose start backend-b")
    time.sleep(10.0)


    with ThreadPoolExecutor(max_workers=20) as ex:
        bodies = list(ex.map(lambda i: get(f"/api/whoami?r=par{i}"), range(80)))
    saw_b = sum(1 for b in bodies if '"backend": "B"' in b)
    revived = {x["address"]: x for x in settled_stats()["backends"]}.get("backend-b:9002", {})
    check("backend_returns_to_rotation",
          revived.get("available") is True and saw_b > 0,
          f"available={revived.get('available')} requests_served_by_B={saw_b}")

    print(f"\n--- Summary ---\ntotal upstream_errors = {upstream_err}")
    failed = [name for name, ok, _ in results if not ok]
    print(f"{len(results) - len(failed)}/{len(results)} passed")
    if failed:
        print("FAILED:", failed)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
