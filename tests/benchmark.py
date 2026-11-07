import argparse
import json
import os
import platform
import re
import shutil
import shlex
import socket
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PY = sys.executable
BACKEND_PORTS = [9201, 9202, 9203, 9204]

BACKEND_DELAYS = [3, 8, 30, 120]
PORT = int(os.environ.get("LB_PORT", "8443"))
REDIS_URL = os.environ.get("REDIS_URL", "")


def sh(cmd, **kw):
    argv = shlex.split(cmd) if isinstance(cmd, str) else cmd
    return subprocess.run(argv, capture_output=True, check=True, text=True, **kw)


def redis_cli(*args):
    return sh(["redis-cli", "-u", REDIS_URL, *args])


def require_tools():
    if not REDIS_URL:
        sys.exit("Set REDIS_URL to a disposable Redis instance; benchmarking erases its database")
    if not all(os.path.isfile(os.path.join(ROOT, "deploy/tls", name)) for name in ("cert.pem", "key.pem")):
        sys.exit("Generate the local TLS certificate and key before benchmarking")
    missing = [t for t in ("wrk", "redis-cli", "curl") if not shutil.which(t)]
    if missing:
        sys.exit(f"missing tools: {', '.join(missing)}")
    if redis_cli("ping").stdout.strip() != "PONG":
        sys.exit(f"redis is not reachable at {REDIS_URL} "
                 f"(start: redis-server --daemonize yes)")


class Stack:
    def __init__(self, workers, cache, algorithm, rate_limit, delay_uniform=None):
        self.workers = workers
        self.cache = cache
        self.algorithm = algorithm
        self.rate_limit = rate_limit
        self.delays = [1] * len(BACKEND_PORTS) if delay_uniform else BACKEND_DELAYS
        self.procs = []

    def _check_alive(self):
        for p in self.procs:
            if p.poll() is not None:
                raise RuntimeError(f"Benchmark process exited with code {p.returncode}: {p.args}")

    def _wait_ready(self, ports):
        deadline = time.monotonic() + 15
        pending = set(ports)
        while pending:
            self._check_alive()
            for port in list(pending):
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                        pending.remove(port)
                except OSError:
                    pass
            if pending:
                if time.monotonic() >= deadline:
                    raise RuntimeError(f"Benchmark startup timed out waiting for ports {sorted(pending)}")
                time.sleep(0.1)
        self._check_alive()

    def __enter__(self):
        try:
            env = dict(os.environ)
            for port, delay in zip(BACKEND_PORTS, self.delays):
                self.procs.append(subprocess.Popen(
                    [PY, os.path.join(ROOT, "tests/fake_http_backend.py"), str(port), str(port),
                     str(delay)], cwd=ROOT, env=env,
                    stdout=subprocess.DEVNULL))
            self._wait_ready(BACKEND_PORTS)
            env.update({
                "LB_HOST": "127.0.0.1", "LB_PORT": str(PORT), "LB_WORKERS": str(self.workers),
                "LB_MODE": "l7", "LB_USE_CACHE": "1" if self.cache else "0",
                "LB_ALGORITHM": self.algorithm, "LB_RATE_LIMIT_RPS": str(self.rate_limit),
                "LB_BACKENDS": ",".join(f"127.0.0.1:{p}" for p in BACKEND_PORTS),
                "REDIS_URL": REDIS_URL,
                "TLS_CERT": os.path.join(ROOT, "deploy/tls/cert.pem"),
                "TLS_KEY": os.path.join(ROOT, "deploy/tls/key.pem"),
                "LB_LOG": "ERROR",
            })
            self.procs.append(subprocess.Popen(
                [PY, os.path.join(ROOT, "core/prod_balancer.py")], cwd=ROOT, env=env,
                stdout=subprocess.DEVNULL))
            self._wait_ready([PORT])
            return self
        except BaseException:
            self._cleanup()
            raise

    def _cleanup(self):
        for p in reversed(self.procs):
            if p.poll() is None:
                p.terminate()
        for p in reversed(self.procs):
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()
        self.procs.clear()

    def __exit__(self, exc_type, *exc):
        try:
            if exc_type is None:
                self._check_alive()
        finally:
            self._cleanup()


def warm(path, n=50):

    for _ in range(n):
        sh(["curl", "-sk", "--max-time", "10", f"https://127.0.0.1:{PORT}{path}", "-H", "Connection: close"])


def stats(path="/_lb/stats"):
    time.sleep(0.6)
    out = sh(["curl", "-sk", "--max-time", "10", f"https://127.0.0.1:{PORT}{path}", "-H", "Connection: close"]).stdout
    return json.loads(out)


def wrk(path, connections, duration, threads=8):
    url = f"https://127.0.0.1:{PORT}{path}"
    command = ["wrk", f"-t{threads}", f"-c{connections}", f"-d{duration}", "--latency", url]
    out = sh(command).stdout
    print(shlex.join(command) + "\n" + out, flush=True)
    rps = avg = p99 = requests = elapsed_seconds = None
    errors = []
    for line in out.splitlines():
        s = line.strip()
        summary = re.match(r"^(\d+) requests in (\d+(?:\.\d+)?)(us|ms|s|m|h)\b", s)
        if summary:
            requests = int(summary[1])
            elapsed_seconds = float(summary[2]) * {
                "us": 0.000001, "ms": 0.001, "s": 1, "m": 60, "h": 3600,
            }[summary[3]]
        if match := re.match(r"^Requests/sec:\s*(\d+(?:\.\d+)?)\s*$", s):
            rps = float(match[1])
        elif match := re.match(r"^Latency\s+(\d+(?:\.\d+)?(?:us|ms|s|m|h))\b", s):
            avg = match[1]
        elif match := re.match(r"^99%\s+(\d+(?:\.\d+)?(?:us|ms|s|m|h))\b", s):
            p99 = match[1]
        elif s.startswith("Socket errors"):
            nums = [int(x) for x in re.findall(r"(?:connect|read|write|timeout)\s+(\d+)", s)]
            errors.append(f"sock={sum(nums)}")
        elif s.startswith("Non-2xx or 3xx"):
            errors.append(f"non2xx={s.split(':')[-1].strip()}")
    result = {"rps": rps, "avg_latency": avg, "p99": p99,
              "requests": requests, "elapsed_seconds": elapsed_seconds}
    missing = [key for key, value in result.items() if value is None]
    if missing:
        raise ValueError(f"Cannot parse wrk output: missing {', '.join(missing)}")
    if elapsed_seconds <= 0:
        raise ValueError("Cannot parse wrk output: elapsed_seconds must be positive")
    result["errors"] = "; ".join(errors) or "0"
    return result


def table(title, headers, rows):
    out = [f"### {title}", "", "| " + " | ".join(headers) + " |",
           "|" + "|".join(["---"] * len(headers)) + "|"]
    out += ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    return "\n".join(out) + "\n"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--quick", action="store_true")
    ap.add_argument("--out", default="")
    args = ap.parse_args()
    require_tools()

    dur = "5s" if args.quick else "15s"
    conns = 100 if args.quick else 400
    worker_counts = [1, 2, 4, 8] if args.quick else [1, 2, 4, 8, 16]
    path = os.path.join(ROOT, args.out) if args.out else None
    header = ("# Benchmark results\n\n"
              "Generated by tests/benchmark.py with wrk on this host.\n\n"
              "Compare configurations only within a scenario: backend delays differ.\n"
              "Client throughput includes error responses; inspect errors and counters.\n"
              "Counter snapshots bracket wrk but can include stats probes/publication lag.\n")
    if path:
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(header + "\n")
    print(header, flush=True)

    def record(section):
        # Close after every entry so interrupted runs retain completed evidence.
        if path:
            with open(path, "a", encoding="utf-8") as fh:
                fh.write(section + "\n")
        print(section, flush=True)

    def evidence(scenario, before, after, result):
        record(f"#### {scenario}: counter snapshots and wrk totals\n\n```json\n"
               + json.dumps({"before": before, "after": after, "wrk": result},
                            indent=2, sort_keys=True) + "\n```\n")

    cpu = next((row["data"] for row in json.loads(sh(["lscpu", "--json"]).stdout)["lscpu"]
                if row["field"] == "Model name:"), platform.machine())
    record(
        f"> Hardware: {cpu or 'unknown'} — {os.cpu_count()} logical CPUs, "
        f"Python {platform.python_version()}, wrk over TLS, {conns} concurrent connections, "
        f"{dur} per scenario.\n")

    print("A) worker scaling ...")
    rows = []
    for w in worker_counts:
        redis_cli("flushdb")
        with Stack(workers=w, cache=False, algorithm="round_robin", rate_limit=0,
                   delay_uniform=True):
            before = stats()
            r = wrk("/api/echo", conns, dur)
            doc = stats()
            evidence(f"A workers={w}", before, doc, r)
        rows.append([w, f"{r['rps']:,.0f}", r["avg_latency"], r["p99"],
                     r["errors"], r["requests"], r["elapsed_seconds"]])
        print(f"   workers={w}: {r['rps']:,.0f} req/s")
    speedup = float(rows[-1][1].replace(",", "")) / float(rows[0][1].replace(",", ""))
    record(table(
        f"A. SO_REUSEPORT scaling (cache off, uniform backends) - speedup {speedup:.1f}×",
        ["worker", "req/s", "mean latency", "p99", "errors", "wrk requests", "wrk seconds"], rows))

    print("B) cache effect ...")
    rows = []
    for label, cache in (("cache off", False), ("cache on", True)):
        with Stack(workers=os.cpu_count(), cache=cache, algorithm="least_latency",
                   rate_limit=0):
            redis_cli("flushdb")
            if cache:
                warm("/api/echo")
            before = stats()
            r = wrk("/api/echo", conns, dur)
            doc = stats()
            evidence(f"B {label}", before, doc, r)
            hit = doc.get("cache", {}).get("hit_ratio_pct", "n/a")
        rows.append([label, f"{r['rps']:,.0f}", r["avg_latency"], r["p99"], hit,
                     r["errors"], r["requests"], r["elapsed_seconds"]])
        print(f"   {label}: {r['rps']:,.0f} req/s hit={hit}%")
    off = float(rows[0][1].replace(",", ""))
    on = float(rows[1][1].replace(",", ""))
    record(table(f"B. Edge caching with heterogeneous backends (Redis, TTL=30s) "
                          f"- speedup {on/off:.1f}×",
                          ["mode", "req/s", "mean latency", "p99", "hit ratio %",
                           "errors", "wrk requests", "wrk seconds"], rows))

    print("C) throttling ...")
    rows = []
    for limit in (0, 5000, 2000):
        with Stack(workers=os.cpu_count(), cache=True, algorithm="least_latency",
                   rate_limit=limit):
            redis_cli("flushdb")
            warm("/api/echo")
            before = stats()
            r = wrk("/api/echo", conns, dur)
            doc = stats()
            evidence(f"C limit={limit or 'unlimited'}", before, doc, r)
            served = doc["requests_served"] - before["requests_served"]
            throttled = doc["throttled"] - before["throttled"]
            accepted = served - throttled
            secs = r["elapsed_seconds"]
        rows.append([limit or "unlimited", f"{accepted / secs:,.0f}",
                     f"{throttled / secs:,.0f}", f"{throttled / max(1, served) * 100:.1f}%",
                     r["errors"], r["requests"], secs])
        print(f"   limit={limit}: accepted={accepted / secs:,.0f}/s throttled={throttled}")
    record(table(
        "C. Dynamic throttling (per-client request rate; Redis token bucket, "
        "shared across workers)",
        ["limit", "accepted req/s", "rejected req/s (429)", "rejected share", "wrk errors",
         "wrk requests", "wrk seconds"],
        rows))

    print("D) routing algorithm distribution ...")
    rows = []
    for algo in ("round_robin", "least_latency", "p2c"):
        with Stack(workers=1, cache=False, algorithm=algo, rate_limit=0):
            redis_cli("flushdb")
            warm("/api/echo", 60)
            before = stats()
            r = wrk("/api/echo?w=1", 50, "6s")
            doc = stats()
            evidence(f"D algorithm={algo}", before, doc, r)
            per = {b["address"].split(":")[-1]: b["requests"] for b in doc.get("backends", [])}
            lat = {b["address"].split(":")[-1]: b["latency_ms"] for b in doc.get("backends", [])}
        rows.append([algo, per, lat, r["avg_latency"], r["errors"],
                     r["requests"], r["elapsed_seconds"]])
        print(f"   {algo}: {per}")
    record(table(
        "D. Traffic across backends with 3/8/30/120 ms delays "
        "(keys are backend ports)",
        ["algorithm", "requests per backend", "measured latency (ms)",
         "client mean latency", "errors", "wrk requests", "wrk seconds"], rows))

    if path:
        print(f"wrote {path}", flush=True)


if __name__ == "__main__":
    main()
