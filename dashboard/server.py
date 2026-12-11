#!/usr/bin/env python3
"""Load Balancer Control Room.

A dependency-free local dashboard that wraps the existing project commands:
live statistics, Docker stack health, test/benchmark jobs with streaming logs,
a request playground and the Persian project reports.

Run from the repository root:
    python3 dashboard/server.py
"""
from __future__ import annotations

import argparse
import base64
import datetime as _dt
import html
import json
import mimetypes
import os
import queue
import re
import select
import shutil
import signal
import socket
import ssl
import subprocess
import sys
import threading
import time
import uuid
from collections import OrderedDict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, unquote, urljoin, urlsplit
from urllib.request import Request, urlopen

DASH_DIR = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(DASH_DIR)
PROJECT_ROOT = os.path.dirname(ROOT)
PRIVATE_DIR = os.path.join(PROJECT_ROOT, "load-balancer-private")
STATIC_DIR = os.path.join(DASH_DIR, "static")
SETTINGS_PATH = os.path.join(DASH_DIR, "settings.json")

VERSION = "1.0.0"
NAME = "Load Balancer Control Room"

DEFAULT_CONFIG = {
    "lb_url": os.environ.get("LB_URL", "https://127.0.0.1:8443"),
    "lb_insecure": True,
    "compose_project": os.environ.get("DASH_COMPOSE_PROJECT", "lb_review"),
    "test_redis_url": os.environ.get("DASH_TEST_REDIS_URL", "redis://127.0.0.1:6391/0"),
    "venv_python": ".venv/bin/python",
    "refresh_ms": 1000,
    "auth_token": os.environ.get("DASH_TOKEN", ""),
}

CONFIG_LOCK = threading.RLock()
CONFIG = dict(DEFAULT_CONFIG)

JOBS: "OrderedDict[str, Job]" = OrderedDict()
JOBS_LOCK = threading.RLock()
MAX_JOBS = 40

ALLOWED_METHODS = {"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"}
COMPOSE_SERVICES = {
    "balancer", "backend-a", "backend-b", "backend-c",
    "redis", "postgres-primary", "postgres-replica", "loadtest",
}

# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------


def now_iso() -> str:
    return _dt.datetime.now().astimezone().isoformat(timespec="seconds")


def load_config() -> None:
    global CONFIG
    data = dict(DEFAULT_CONFIG)
    try:
        with open(SETTINGS_PATH, "r", encoding="utf-8") as fh:
            saved = json.load(fh)
        if isinstance(saved, dict):
            for key in DEFAULT_CONFIG:
                if key in saved:
                    data[key] = saved[key]
    except FileNotFoundError:
        pass
    except Exception:
        pass
    # Environment always wins for secrets and deployment-specific values.
    for env, key in (
        ("LB_URL", "lb_url"),
        ("DASH_COMPOSE_PROJECT", "compose_project"),
        ("DASH_TEST_REDIS_URL", "test_redis_url"),
        ("DASH_TOKEN", "auth_token"),
    ):
        if os.environ.get(env):
            data[key] = os.environ[env]
    CONFIG = data
    _clean_venv_python()


def _clean_venv_python() -> None:
    value = str(CONFIG.get("venv_python") or ".venv/bin/python")
    CONFIG["venv_python"] = value


def save_config() -> None:
    with CONFIG_LOCK:
        public = dict(CONFIG)
    tmp = SETTINGS_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(public, fh, ensure_ascii=False, indent=2)
    os.replace(tmp, SETTINGS_PATH)


def public_config() -> dict:
    with CONFIG_LOCK:
        cfg = dict(CONFIG)
    cfg["auth_token_set"] = bool(cfg.pop("auth_token", ""))
    return cfg


def auth_token() -> str:
    with CONFIG_LOCK:
        return str(CONFIG.get("auth_token") or "")


def check_auth(headers, query) -> bool:
    expected = auth_token()
    if not expected:
        return True
    supplied = headers.get("X-Dashboard-Token") or headers.get("x-dashboard-token") or ""
    if not supplied:
        supplied = (query.get("token") or [""])[0]
    return supplied == expected


def resolve_venv_python() -> str:
    raw = str(CONFIG.get("venv_python") or ".venv/bin/python")
    path = raw if os.path.isabs(raw) else os.path.join(ROOT, raw)
    if os.path.exists(path):
        return path
    return sys.executable


def lb_host_port() -> tuple[str, int]:
    parts = urlsplit(str(CONFIG.get("lb_url") or "https://127.0.0.1:8443"))
    return parts.hostname or "127.0.0.1", int(parts.port or 8443)


def ssl_context():
    if bool(CONFIG.get("lb_insecure", True)):
        return ssl._create_unverified_context()
    return ssl.create_default_context()


def http_request(path: str, method: str = "GET", headers=None, body=None,
                 timeout: float = 8.0) -> dict:
    base = str(CONFIG.get("lb_url") or "").rstrip("/")
    if not path.startswith("/"):
        path = "/" + path
    url = base + path
    hdrs = {"User-Agent": "lb-control-room/1.0", "Connection": "close"}
    hdrs.update(headers or {})
    data = body
    if isinstance(data, str):
        data = data.encode("utf-8")
    started = time.perf_counter()
    req = Request(url, data=data, headers=hdrs, method=method.upper())
    try:
        with urlopen(req, timeout=timeout, context=ssl_context()) as resp:
            raw = resp.read()
            status = resp.status
            reason = resp.reason
            resp_headers = list(resp.headers.items())
    except HTTPError as exc:
        raw = exc.read() if hasattr(exc, "read") else b""
        status = exc.code
        reason = exc.reason
        resp_headers = list(exc.headers.items()) if exc.headers else []
    except URLError as exc:
        return {"ok": False, "error": f"{exc.reason.__class__.__name__}: {exc.reason}",
                "url": url, "elapsed_ms": round((time.perf_counter() - started) * 1000, 2)}
    except Exception as exc:  # timeout, ssl, connection reset
        return {"ok": False, "error": f"{exc.__class__.__name__}: {exc}",
                "url": url, "elapsed_ms": round((time.perf_counter() - started) * 1000, 2)}

    elapsed = round((time.perf_counter() - started) * 1000, 2)
    parsed = None
    text = ""
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        text = raw.decode("utf-8", errors="replace")
    if "application/json" in " ".join(v for k, v in resp_headers if k.lower() == "content-type"):
        try:
            parsed = json.loads(text)
        except Exception:
            parsed = None
    return {
        "ok": True,
        "url": url,
        "status": status,
        "reason": reason,
        "headers": resp_headers,
        "body": text,
        "json": parsed,
        "size": len(raw),
        "elapsed_ms": elapsed,
    }


def run_cmd(cmd, timeout: float = 8.0, env=None) -> dict:
    try:
        proc = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True,
                              timeout=timeout, env=env)
        return {"ok": proc.returncode == 0, "code": proc.returncode,
                "stdout": proc.stdout.strip(), "stderr": proc.stderr.strip(),
                "cmd": cmd}
    except FileNotFoundError:
        return {"ok": False, "code": 127, "stdout": "", "stderr": "command not found",
                "cmd": cmd}
    except subprocess.TimeoutExpired:
        return {"ok": False, "code": 124, "stdout": "", "stderr": "timed out",
                "cmd": cmd}
    except Exception as exc:
        return {"ok": False, "code": 1, "stdout": "", "stderr": str(exc), "cmd": cmd}


def compose(*args: str) -> list[str]:
    with CONFIG_LOCK:
        project = str(CONFIG.get("compose_project") or "lb_review")
    return ["docker", "compose", "-p", project, *args]


def compose_env() -> dict:
    env = os.environ.copy()
    with CONFIG_LOCK:
        env["COMPOSE_PROJECT_NAME"] = str(CONFIG.get("compose_project") or "lb_review")
    env.setdefault("PYTHONUNBUFFERED", "1")
    return env


def parse_compose_ps(raw: str) -> list[dict]:
    raw = (raw or "").strip()
    if not raw:
        return []
    items = []
    try:
        parsed = json.loads(raw)
        items = parsed if isinstance(parsed, list) else [parsed]
    except Exception:
        for line in raw.splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                items.append(json.loads(line))
            except Exception:
                continue
    out = []
    for item in items:
        if not isinstance(item, dict):
            continue
        publishers = item.get("Publishers") or []
        ports = []
        for pub in publishers if isinstance(publishers, list) else []:
            if isinstance(pub, dict) and pub.get("PublishedPort"):
                host = pub.get("URL") or "0.0.0.0"
                ports.append(f"{host}:{pub.get('PublishedPort')}->{pub.get('TargetPort')}")
        out.append({
            "name": item.get("Name") or item.get("name") or "",
            "service": item.get("Service") or item.get("service") or "",
            "state": (item.get("State") or item.get("state") or "").lower(),
            "status": item.get("Status") or item.get("status") or "",
            "health": (item.get("Health") or item.get("health") or "").lower(),
            "image": item.get("Image") or item.get("image") or "",
            "ports": ", ".join(ports) if ports else (item.get("Ports") or ""),
        })
    return out


def stack_snapshot() -> dict:
    if not shutil.which("docker"):
        return {"ok": False, "error": "docker not installed", "containers": [],
                "project": CONFIG.get("compose_project")}
    res = run_cmd(compose("ps", "--format", "json"), timeout=15, env=compose_env())
    containers = parse_compose_ps(res.get("stdout", ""))
    return {
        "ok": res.get("ok", False),
        "project": CONFIG.get("compose_project"),
        "containers": containers,
        "error": res.get("stderr") if not res.get("ok") else "",
    }


def tls_snapshot() -> dict:
    cert = os.path.join(ROOT, "deploy", "tls", "cert.pem")
    key = os.path.join(ROOT, "deploy", "tls", "key.pem")
    out = {
        "ok": os.path.exists(cert) and os.path.exists(key),
        "cert_path": cert,
        "key_path": key,
        "cert_exists": os.path.exists(cert),
        "key_exists": os.path.exists(key),
    }
    if not out["cert_exists"]:
        return out
    try:
        decoded = ssl._ssl._test_decode_cert(cert)  # type: ignore[attr-defined]
        not_before = decoded.get("notBefore", "")
        not_after = decoded.get("notAfter", "")
        nb = _dt.datetime.strptime(not_before, "%b %d %H:%M:%S %Y %Z").replace(
            tzinfo=_dt.timezone.utc)
        na = _dt.datetime.strptime(not_after, "%b %d %H:%M:%S %Y %Z").replace(
            tzinfo=_dt.timezone.utc)
        subject = decoded.get("subject", ())
        issuer = decoded.get("issuer", ())
        days_left = (na - _dt.datetime.now(_dt.timezone.utc)).days
        out["cert"] = {
            "subject": ", ".join(f"{k}={v}" for part in subject for k, v in part),
            "issuer": ", ".join(f"{k}={v}" for part in issuer for k, v in part),
            "not_before": nb.isoformat(),
            "not_after": na.isoformat(),
            "days_left": days_left,
            "expired": days_left < 0,
        }
    except Exception as exc:
        out["cert"] = {"error": f"{exc.__class__.__name__}: {exc}"}
    return out


def redis_snapshot() -> dict:
    with CONFIG_LOCK:
        url = str(CONFIG.get("test_redis_url") or "")
    if not shutil.which("redis-cli"):
        return {"ok": False, "url": url, "error": "redis-cli not installed"}
    ping = run_cmd(["redis-cli", "-u", url, "ping"], timeout=5)
    if not ping.get("ok"):
        return {"ok": False, "url": url, "error": ping.get("stderr") or "no response"}
    reply = (ping.get("stdout") or "").strip()
    if reply.upper() != "PONG":
        return {"ok": False, "url": url, "error": reply or "no PONG"}
    size = run_cmd(["redis-cli", "-u", url, "dbsize"], timeout=5)
    return {"ok": True, "url": url, "ping": reply,
            "dbsize": int((size.get("stdout") or "0").strip() or 0)
            if size.get("ok") else None}


def db_snapshot() -> dict:
    if not shutil.which("docker"):
        return {"ok": False, "error": "docker not installed"}
    env = compose_env()
    def psql(service: str, sql: str) -> dict:
        return run_cmd(compose("exec", "-T", service, "psql", "-U", "postgres",
                               "-d", "lbdb", "-At", "-F", "|", "-c", sql),
                       timeout=10, env=env)
    primary = psql("postgres-primary", "SELECT count(*) FROM users;")
    replica = psql("postgres-replica", "SELECT count(*) FROM users;")
    repl = psql("postgres-primary",
                "SELECT client_addr::text, state, sync_state, "
                "pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn)::bigint "
                "FROM pg_stat_replication;")
    def count_of(res: dict):
        try:
            return int((res.get("stdout") or "").strip().splitlines()[0])
        except Exception:
            return None
    rows = []
    if repl.get("ok"):
        for line in (repl.get("stdout") or "").splitlines():
            cols = line.split("|")
            if len(cols) >= 4:
                rows.append({"client": cols[0], "state": cols[1],
                             "sync_state": cols[2], "lag_bytes": cols[3]})
    return {
        "ok": bool(primary.get("ok") or replica.get("ok")),
        "primary_users": count_of(primary) if primary.get("ok") else None,
        "replica_users": count_of(replica) if replica.get("ok") else None,
        "replication": rows,
        "errors": {
            "primary": primary.get("stderr") if not primary.get("ok") else "",
            "replica": replica.get("stderr") if not replica.get("ok") else "",
        },
    }


def preflight_snapshot() -> dict:
    venv = str(CONFIG.get("venv_python") or ".venv/bin/python")
    venv_path = venv if os.path.isabs(venv) else os.path.join(ROOT, venv)
    venv_ok = os.path.exists(venv_path)
    deps_ok = False
    deps_detail = "virtualenv missing"
    if venv_ok:
        res = run_cmd([venv_path, "-c", "import redis, asyncpg, pytest"],
                      timeout=8)
        deps_ok = bool(res.get("ok"))
        deps_detail = "redis + asyncpg + pytest" if deps_ok else (res.get("stderr") or "missing packages")
    redis = redis_snapshot()
    tls = tls_snapshot()
    cert = tls.get("cert") if isinstance(tls.get("cert"), dict) else {}
    cert_ok = bool(cert.get("not_after") and not cert.get("expired"))
    tls_valid = bool(tls.get("ok") and cert_ok)
    if not tls.get("ok"):
        tls_detail = "missing deploy/tls files"
    elif cert.get("expired"):
        tls_detail = f"expired {abs(cert.get('days_left', 0))} days ago"
    elif not cert_ok:
        tls_detail = cert.get("error") or "certificate unreadable"
    else:
        tls_detail = f"expires in {cert.get('days_left')} days"
    stats = http_request("/_lb/stats", timeout=3)
    docker_ok = bool(shutil.which("docker"))
    checks = [
        {"id": "docker", "label": "Docker", "ok": docker_ok,
         "detail": "docker available" if docker_ok else "docker not found"},
        {"id": "venv", "label": "Virtualenv", "ok": venv_ok,
         "detail": venv_path if venv_ok else "run Setup virtualenv"},
        {"id": "deps", "label": "Python packages", "ok": deps_ok,
         "detail": deps_detail},
        {"id": "redis", "label": "Test Redis :6391", "ok": bool(redis.get("ok")),
         "detail": redis.get("ping") if redis.get("ok") else (redis.get("error") or "not running")},
        {"id": "tls", "label": "TLS certificate", "ok": tls_valid,
         "detail": tls_detail},
        {"id": "lb", "label": "Load balancer", "ok": bool(stats.get("ok")),
         "detail": f"HTTP {stats.get('status')}" if stats.get("ok") else (stats.get("error") or "offline")},
        {"id": "wrk", "label": "wrk (benchmark)", "ok": bool(shutil.which("wrk")),
         "detail": "wrk available" if shutil.which("wrk") else "wrk not installed"},
        {"id": "curl", "label": "curl", "ok": bool(shutil.which("curl")),
         "detail": "curl available" if shutil.which("curl") else "curl not installed"},
    ]
    essential = {"docker", "venv", "deps", "redis", "tls"}
    return {"checks": checks,
            "ready": all(c["ok"] for c in checks if c["id"] in essential)}


# ---------------------------------------------------------------------------
# jobs
# ---------------------------------------------------------------------------


class Job:
    def __init__(self, kind: str, label: str, cmd: list[str], env: dict):
        self.id = uuid.uuid4().hex[:10]
        self.kind = kind
        self.label = label
        self.cmd = cmd
        self.env = env
        self.status = "queued"
        self.exit_code = None
        self.created = time.time()
        self.started = None
        self.finished = None
        self.lines: list[str] = []
        self.lock = threading.RLock()
        self.subscribers: set[queue.Queue] = set()
        self.proc: subprocess.Popen | None = None
        self.cancelled = False

    def append(self, line: str) -> None:
        line = str(line).replace("\r", "")
        with self.lock:
            self.lines.append(line)
            if len(self.lines) > 5000:
                del self.lines[:1000]
            subscribers = list(self.subscribers)
        for sub in subscribers:
            try:
                sub.put_nowait(line)
            except Exception:
                pass

    def subscribe(self) -> queue.Queue:
        q: queue.Queue = queue.Queue()
        with self.lock:
            self.subscribers.add(q)
        return q

    def unsubscribe(self, q: queue.Queue) -> None:
        with self.lock:
            self.subscribers.discard(q)

    def public(self, include_lines: bool = False) -> dict:
        with self.lock:
            data = {
                "id": self.id,
                "kind": self.kind,
                "label": self.label,
                "cmd": self.cmd,
                "status": self.status,
                "exit_code": self.exit_code,
                "created": self.created,
                "started": self.started,
                "finished": self.finished,
                "lines_count": len(self.lines),
                "summary": summarize_job(self.kind, self.lines, self.status),
            }
            if include_lines:
                data["lines"] = list(self.lines[-2500:])
        return data

    def run(self) -> None:
        self.status = "running"
        self.started = time.time()
        try:
            self.proc = subprocess.Popen(
                self.cmd, cwd=ROOT, env=self.env, stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT, text=True, bufsize=1,
                start_new_session=True,
            )
            self.append(f"$ {' '.join(self.cmd)}")
            self.append(f"[started {now_iso()}]")
            assert self.proc.stdout is not None
            for line in self.proc.stdout:
                self.append(line.rstrip("\n"))
            code = self.proc.wait()
            self.exit_code = code
            self.status = "cancelled" if self.cancelled else ("succeeded" if code == 0 else "failed")
            self.append(f"[exit {code} at {now_iso()}]")
        except FileNotFoundError as exc:
            self.exit_code = 127
            self.status = "failed"
            self.append(f"[error] {exc}")
        except Exception as exc:
            self.exit_code = 1
            self.status = "failed"
            self.append(f"[error] {exc.__class__.__name__}: {exc}")
        finally:
            self.finished = time.time()
            with self.lock:
                subscribers = list(self.subscribers)
            for sub in subscribers:
                try:
                    sub.put_nowait(None)
                except Exception:
                    pass

    def cancel(self) -> None:
        self.cancelled = True
        proc = self.proc
        if not proc or proc.poll() is not None:
            if self.status in ("queued",):
                self.status = "cancelled"
                self.finished = time.time()
            return
        self.append("[cancel] sending SIGTERM")
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
        except Exception:
            try:
                proc.terminate()
            except Exception:
                pass
        def later():
            time.sleep(4)
            if proc.poll() is None:
                try:
                    os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
                except Exception:
                    try:
                        proc.kill()
                    except Exception:
                        pass
        threading.Thread(target=later, daemon=True).start()


def summarize_job(kind: str, lines: list[str], status: str) -> str:
    text = "\n".join(lines[-400:])
    if kind == "pytest":
        matches = re.findall(r"(?:=+\s*)?(\d+)\s+passed(?:[^\n]*)", text)
        if matches:
            return f"{matches[-1]} passed"
        if "failed" in text:
            m = re.search(r"(\d+)\s+failed", text)
            if m:
                return f"{m.group(1)} failed"
    if kind == "verify_stack":
        m = re.findall(r"(\d+)/(\d+)\s+passed", text)
        if m:
            return f"{m[-1][0]}/{m[-1][1]} checks passed"
        if "FAIL" in text:
            return "failed"
    if kind.startswith("benchmark"):
        m = re.findall(r"([\d,]+)\s+req/s", text)
        if m:
            return f"last {m[-1]} req/s"
        if "wrote " in text:
            return "finished"
    if kind.startswith("compose"):
        if status == "succeeded":
            return "done"
    return {"queued": "queued", "running": "running", "succeeded": "ok",
            "failed": "failed", "cancelled": "cancelled"}.get(status, status)


def job_spec(kind: str, params: dict):
    py = resolve_venv_python()
    env = compose_env()
    with CONFIG_LOCK:
        redis_url = str(CONFIG.get("test_redis_url") or "")
        project = str(CONFIG.get("compose_project") or "lb_review")
        lb_url = str(CONFIG.get("lb_url") or "https://127.0.0.1:8443")
    host, port = lb_host_port()
    env["REDIS_URL"] = redis_url
    env["COMPOSE_PROJECT_NAME"] = project
    env["PYTHONUNBUFFERED"] = "1"

    if kind == "pytest":
        return "pytest suite (215 tests)", [py, "-m", "pytest", "-q", "-ra"], env
    if kind == "verify_stack":
        env["LB_PORT"] = str(port)
        env["VERIFY_HOST"] = host
        return "Docker stack verification (15 checks)", [py, "tests/verify_stack.py"], env
    if kind == "benchmark_quick":
        # The benchmark starts its own balancer, so it must not collide with
        # the running stack listener (8443).
        env["LB_PORT"] = str(params.get("port") or 9443)
        return "Quick benchmark (wrk, 5s scenarios)", [py, "tests/benchmark.py", "--quick"], env
    if kind == "benchmark_full":
        env["LB_PORT"] = str(params.get("port") or 9443)
        return "Full benchmark (wrk, 15s scenarios)", [py, "tests/benchmark.py"], env
    if kind == "venv_setup":
        return "create virtualenv", [sys.executable, "-m", "venv", ".venv"], env
    if kind == "pip_install":
        if not os.path.exists(py):
            return "install requirements", [sys.executable, "-m", "pip", "install",
                                            "-r", "requirements.txt"], env
        return "install requirements", [py, "-m", "pip", "install", "-r", "requirements.txt"], env
    if kind == "test_redis_start":
        if shutil.which("redis-server") is None:
            raise ValueError("redis-server not installed on the host")
        check = run_cmd(["redis-cli", "-u", redis_url, "ping"], timeout=3)
        if check.get("ok") and (check.get("stdout") or "").strip().upper() == "PONG":
            return "test redis already running", ["true"], env
        parts = urlsplit(redis_url)
        rport = str(parts.port or 6391)
        return "start disposable test Redis", [
            "redis-server", "--bind", "127.0.0.1", "--port", rport,
            "--save", "", "--appendonly", "no", "--daemonize", "yes",
            "--pidfile", "/tmp/lb-dashboard-redis.pid",
            "--logfile", "/tmp/lb-dashboard-redis.log",
        ], env
    if kind == "test_redis_stop":
        return "stop test Redis", ["redis-cli", "-u", redis_url, "shutdown", "nosave"], env
    if kind == "gen_tls":
        if params.get("confirm") != "REGENERATE":
            raise ValueError("TLS regeneration requires confirm=REGENERATE")
        return "regenerate local TLS certificate", [
            "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "30",
            "-keyout", "deploy/tls/key.pem", "-out", "deploy/tls/cert.pem",
            "-subj", "/CN=localhost",
            "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1",
        ], env
    if kind == "cache_flush":
        return "flush Redis cache (FLUSHDB)", compose("exec", "-T", "redis",
                                                       "redis-cli", "FLUSHDB"), env
    if kind.startswith("compose_"):
        action = kind.split("_", 1)[1]
        if action == "restart_service":
            service = str(params.get("service") or "")
            if service not in COMPOSE_SERVICES:
                raise ValueError("unknown compose service")
            return f"restart {service}", compose("restart", service), env
        mapping = {
            "up": ("docker compose up -d --build --wait", compose("up", "-d", "--build", "--wait")),
            "down": ("docker compose down", compose("down")),
            "stop": ("docker compose stop", compose("stop")),
            "start": ("docker compose start", compose("start")),
            "restart": ("docker compose restart", compose("restart")),
            "build": ("docker compose build", compose("build")),
        }
        if action not in mapping:
            raise ValueError("unknown compose action")
        label, cmd = mapping[action]
        return label, cmd, env
    raise ValueError(f"unknown job kind: {kind}")


def spawn_job(kind: str, params: dict) -> dict:
    label, cmd, env = job_spec(kind, params)
    job = Job(kind, label, cmd, env)
    thread = threading.Thread(target=job.run, daemon=True)
    with JOBS_LOCK:
        JOBS[job.id] = job
        while len(JOBS) > MAX_JOBS:
            old_id, old = next(iter(JOBS.items()))
            if old.status == "running":
                break
            JOBS.pop(old_id, None)
    thread.start()
    return job.public()


def get_job(job_id: str) -> Job | None:
    with JOBS_LOCK:
        return JOBS.get(job_id)


# ---------------------------------------------------------------------------
# reports
# ---------------------------------------------------------------------------


REPORT_ROOTS = {
    "private": PRIVATE_DIR,
    "clean": ROOT,
    "dashboard": DASH_DIR,
}
TEXT_EXT = {".md", ".txt", ".log", ".json", ".ini", ".yml", ".yaml", ".py"}
BINARY_EXT = {".pdf", ".pptx", ".html"}
# Keep the browser responsive: huge evidence logs stay on disk and are not
# offered as inline documents.
MAX_TEXT_REPORT = 512 * 1024
MAX_BINARY_REPORT = 64 * 1024 * 1024
REPORT_IGNORE = ("archive", "original-guides", "__pycache__", ".git", "node_modules",
                 "presentation")


def _safe_path(source: str, rel: str) -> str | None:
    root = REPORT_ROOTS.get(source)
    if not root:
        return None
    root = os.path.realpath(root)
    target = os.path.realpath(os.path.join(root, rel))
    try:
        if os.path.commonpath([root, target]) != root:
            return None
    except ValueError:
        return None
    if not os.path.isfile(target):
        return None
    return target


def _first_heading(path: str) -> str:
    try:
        with open(path, "r", encoding="utf-8", errors="replace") as fh:
            for _ in range(80):
                line = fh.readline()
                if line.startswith("# "):
                    return line[2:].strip()
                if line.startswith("## "):
                    return line[3:].strip()
    except Exception:
        pass
    return ""


def report_list() -> list[dict]:
    reports = []
    seen = set()
    for source, root in REPORT_ROOTS.items():
        if not os.path.isdir(root):
            continue
        for dirpath, dirnames, filenames in os.walk(root):
            dirnames[:] = sorted(d for d in dirnames if d not in REPORT_IGNORE
                                 and not d.startswith("."))
            rel_dir = os.path.relpath(dirpath, root)
            depth = 0 if rel_dir == "." else rel_dir.count(os.sep) + 1
            if depth > 2:
                dirnames[:] = []
                continue
            for filename in sorted(filenames):
                ext = os.path.splitext(filename)[1].lower()
                if ext not in TEXT_EXT | BINARY_EXT:
                    continue
                full = os.path.join(dirpath, filename)
                try:
                    size = os.path.getsize(full)
                except OSError:
                    continue
                limit = MAX_TEXT_REPORT if ext in TEXT_EXT else MAX_BINARY_REPORT
                if size > limit:
                    continue
                rel = os.path.relpath(full, root)
                key = (source, rel)
                if key in seen:
                    continue
                # Keep the list focused: only README/dashboard docs from the code tree.
                if source == "clean" and rel != "README.md":
                    continue
                if source == "dashboard" and not rel.endswith("README_FA.md"):
                    continue
                if source == "private" and filename.startswith("."):
                    continue
                seen.add(key)
                group = "private"
                if rel.startswith("reports"):
                    group = "reports"
                elif rel.startswith("verification"):
                    group = "verification"
                elif source != "private":
                    group = source
                title = _first_heading(full) if ext == ".md" else ""
                reports.append({
                    "source": source,
                    "path": rel,
                    "title": title or filename,
                    "name": filename,
                    "group": group,
                    "kind": ext.lstrip("."),
                    "size": size,
                    "mtime": os.path.getmtime(full),
                })
    order = {"private": 0, "reports": 1, "verification": 2, "clean": 3, "dashboard": 4}
    reports.sort(key=lambda r: (order.get(r["group"], 9), r["path"]))
    return reports


# ---------------------------------------------------------------------------
# HTTP handler
# ---------------------------------------------------------------------------


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "LBControlRoom/" + VERSION

    def log_message(self, fmt, *args):
        if os.environ.get("DASH_VERBOSE"):
            sys.stderr.write("%s %s\n" % (self.address_string(), fmt % args))

    # -- plumbing -----------------------------------------------------------

    def _query(self):
        return parse_qs(urlsplit(self.path).query)

    def _route(self):
        return urlsplit(self.path).path

    def _authorized(self) -> bool:
        return check_auth(self.headers, self._query())

    def _send(self, status: int, body: bytes, content_type: str,
              extra=None, close: bool = False):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        for key, value in (extra or {}).items():
            self.send_header(key, value)
        if close:
            self.send_header("Connection", "close")
            self.close_connection = True
        self.end_headers()
        if self.command != "HEAD":
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass

    def _json(self, data, status: int = 200):
        body = json.dumps(data, ensure_ascii=False, default=str).encode("utf-8")
        self._send(status, body, "application/json; charset=utf-8")

    def _error(self, status: int, message: str, **extra):
        payload = {"ok": False, "error": message}
        payload.update(extra)
        self._json(payload, status)

    def _read_json(self) -> dict:
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0:
            return {}
        if length > 2_000_000:
            raise ValueError("request body too large")
        raw = self.rfile.read(length)
        try:
            data = json.loads(raw.decode("utf-8"))
        except Exception as exc:
            raise ValueError(f"invalid JSON: {exc}")
        return data if isinstance(data, dict) else {}

    def _require_auth(self) -> bool:
        if self._authorized():
            return True
        self._error(401, "Authentication required", auth_required=True)
        return False

    def _sse_start(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-cache, no-store")
        self.send_header("Connection", "close")
        self.send_header("X-Accel-Buffering", "no")
        self.end_headers()
        self.close_connection = True

    def _sse(self, payload, event: str | None = None) -> bool:
        try:
            prefix = f"event: {event}\n" if event else ""
            self.wfile.write((prefix + "data: " +
                              json.dumps(payload, ensure_ascii=False, default=str) +
                              "\n\n").encode("utf-8"))
            self.wfile.flush()
            return True
        except (BrokenPipeError, ConnectionResetError, OSError):
            return False

    def _client_gone(self) -> bool:
        """Detect a closed SSE client even when the socket buffer still accepts writes."""
        try:
            readable, _, _ = select.select([self.connection], [], [], 0)
            if readable:
                return self.connection.recv(1, socket.MSG_PEEK) == b""
        except (OSError, ValueError):
            return True
        return False

    # -- verbs --------------------------------------------------------------

    def do_GET(self):
        try:
            self._handle_get()
        except Exception as exc:
            self._error(500, f"{exc.__class__.__name__}: {exc}")

    def do_POST(self):
        try:
            self._handle_post()
        except ValueError as exc:
            self._error(400, str(exc))
        except Exception as exc:
            self._error(500, f"{exc.__class__.__name__}: {exc}")

    def do_DELETE(self):
        if not self._require_auth():
            return
        route = self._route()
        m = re.match(r"^/api/jobs/([0-9a-f]+)$", route)
        if not m:
            self._error(404, "not found")
            return
        with JOBS_LOCK:
            job = JOBS.pop(m.group(1), None)
        if not job:
            self._error(404, "job not found")
            return
        job.cancel()
        self._json({"ok": True, "id": m.group(1)})

    # -- GET routes ---------------------------------------------------------

    def _handle_get(self):
        route = self._route()
        query = self._query()

        if route in ("/", "/index.html"):
            return self._serve_static("index.html")
        if route.startswith("/static/"):
            return self._serve_static(route[len("/static/"):])
        if route == "/favicon.ico":
            self._send(204, b"", "image/x-icon")
            return

        if not self._require_auth():
            return

        if route == "/api/health":
            return self._json({
                "ok": True, "name": NAME, "version": VERSION,
                "root": ROOT, "private_root": PRIVATE_DIR,
                "auth_required": bool(auth_token()),
                "config": public_config(),
                "python": sys.version.split()[0],
                "pid": os.getpid(),
                "time": now_iso(),
            })
        if route == "/api/config":
            return self._json({"ok": True, "config": public_config()})
        if route == "/api/stats":
            return self._json(self._stats_payload())
        if route == "/api/stats/stream":
            return self._stats_stream()
        if route == "/api/preflight":
            return self._json({"ok": True, **preflight_snapshot()})
        if route == "/api/stack":
            return self._json({"ok": True, **stack_snapshot()})
        if route == "/api/tls":
            return self._json({"ok": True, **tls_snapshot()})
        if route == "/api/redis":
            return self._json({"ok": True, **redis_snapshot()})
        if route == "/api/db":
            return self._json({"ok": True, **db_snapshot()})
        if route == "/api/jobs":
            with JOBS_LOCK:
                jobs = [j.public() for j in reversed(JOBS.values())]
            return self._json({"ok": True, "jobs": jobs})
        m = re.match(r"^/api/jobs/([0-9a-f]+)$", route)
        if m:
            job = get_job(m.group(1))
            return self._json({"ok": True, "job": job.public(include_lines=True)}
                              if job else {"ok": False, "error": "job not found"},
                              200 if job else 404)
        m = re.match(r"^/api/jobs/([0-9a-f]+)/stream$", route)
        if m:
            return self._job_stream(m.group(1))
        if route == "/api/logs/stream":
            return self._logs_stream(query)
        if route == "/api/reports":
            return self._json({"ok": True, "reports": report_list()})
        if route == "/api/reports/content":
            source = (query.get("source") or ["private"])[0]
            rel = (query.get("path") or [""])[0]
            target = _safe_path(source, rel)
            if not target:
                return self._error(404, "report not found")
            ext = os.path.splitext(target)[1].lower()
            if ext not in TEXT_EXT:
                return self._error(415, "not a text report")
            if os.path.getsize(target) > MAX_TEXT_REPORT:
                return self._error(413, "report is too large to render; use the raw file")
            try:
                with open(target, "r", encoding="utf-8", errors="replace") as fh:
                    content = fh.read()
            except Exception as exc:
                return self._error(500, str(exc))
            return self._json({"ok": True, "source": source, "path": rel,
                               "title": _first_heading(target) or os.path.basename(target),
                               "content": content})
        if route == "/api/reports/file":
            source = (query.get("source") or ["private"])[0]
            rel = (query.get("path") or [""])[0]
            target = _safe_path(source, rel)
            if not target:
                return self._error(404, "report not found")
            return self._serve_file(target)
        self._error(404, "not found")

    # -- POST routes --------------------------------------------------------

    def _handle_post(self):
        if not self._require_auth():
            return
        route = self._route()
        data = self._read_json()

        if route == "/api/config":
            allowed = {"lb_url", "lb_insecure", "compose_project", "test_redis_url",
                       "venv_python", "refresh_ms", "auth_token"}
            changed = {}
            with CONFIG_LOCK:
                for key in allowed:
                    if key in data:
                        value = data[key]
                        if key == "refresh_ms":
                            value = max(250, min(30000, int(value)))
                        elif key == "lb_insecure":
                            value = bool(value)
                        elif key != "auth_token":
                            value = str(value).strip()
                        CONFIG[key] = value
                        changed[key] = value
            save_config()
            return self._json({"ok": True, "config": public_config(),
                               "changed": sorted(changed)})
        if route == "/api/jobs":
            kind = str(data.get("kind") or "").strip()
            params = data.get("params") if isinstance(data.get("params"), dict) else {}
            try:
                job = spawn_job(kind, params)
            except ValueError as exc:
                return self._error(400, str(exc))
            return self._json({"ok": True, "job": job})
        m = re.match(r"^/api/jobs/([0-9a-f]+)/cancel$", route)
        if m:
            job = get_job(m.group(1))
            if not job:
                return self._error(404, "job not found")
            job.cancel()
            return self._json({"ok": True, "job": job.public()})
        m = re.match(r"^/api/stack/([a-z_]+)$", route)
        if m:
            action = m.group(1)
            try:
                kind = f"compose_{action}"
                job = spawn_job(kind, data if isinstance(data, dict) else {})
            except ValueError as exc:
                return self._error(400, str(exc))
            return self._json({"ok": True, "job": job})
        if route == "/api/request":
            method = str(data.get("method") or "GET").upper()
            if method not in ALLOWED_METHODS:
                return self._error(400, "method not allowed")
            path = str(data.get("path") or "/")
            headers = data.get("headers") or {}
            if not isinstance(headers, dict):
                return self._error(400, "headers must be an object")
            body = data.get("body")
            result = http_request(path, method=method, headers=headers, body=body,
                                  timeout=30)
            return self._json(result)
        if route == "/api/cache/flush":
            if data.get("confirm") != "FLUSHDB":
                return self._error(400, "confirm=FLUSHDB required")
            try:
                job = spawn_job("cache_flush", {})
            except ValueError as exc:
                return self._error(400, str(exc))
            return self._json({"ok": True, "job": job})
        if route == "/api/db/query":
            # Deliberately not exposed: arbitrary SQL would turn the dashboard
            # into an unauthenticated remote database client.
            return self._error(403, "arbitrary SQL is not exposed")
        self._error(404, "not found")

    # -- stats --------------------------------------------------------------

    def _stats_payload(self) -> dict:
        res = http_request("/_lb/stats", timeout=4)
        if not res.get("ok"):
            return {"ok": False, "error": res.get("error") or f"HTTP {res.get('status')}",
                    "stats": None, "url": res.get("url"), "fetched_at": now_iso()}
        stats = res.get("json")
        if stats is None:
            return {"ok": False, "error": "invalid JSON from /_lb/stats",
                    "stats": None, "url": res.get("url"), "fetched_at": now_iso()}
        return {"ok": True, "stats": stats, "url": res.get("url"),
                "elapsed_ms": res.get("elapsed_ms"), "fetched_at": now_iso()}

    def _stats_stream(self):
        self._sse_start()
        with CONFIG_LOCK:
            interval = max(0.35, float(CONFIG.get("refresh_ms") or 1000) / 1000.0)
        while True:
            if self._client_gone():
                return
            payload = self._stats_payload()
            if not self._sse({"type": "stats", **payload}):
                return
            time.sleep(interval)

    def _job_stream(self, job_id: str):
        job = get_job(job_id)
        if not job:
            return self._error(404, "job not found")
        try:
            after = max(0, int((self._query().get("after") or ["0"])[0]))
        except ValueError:
            after = 0
        self._sse_start()
        # Replay the current buffer, then follow live output.
        with job.lock:
            replay = list(job.lines)[after:]
            status = job.status
            exit_code = job.exit_code
        for line in replay:
            if not self._sse({"type": "line", "line": line}):
                return
        if not self._sse({"type": "status", "status": status, "exit_code": exit_code}):
            return
        if status in ("succeeded", "failed", "cancelled"):
            self._sse({"type": "done", "status": status, "exit_code": exit_code}, "done")
            return
        sub = job.subscribe()
        last_ping = time.monotonic()
        try:
            while True:
                if self._client_gone():
                    return
                try:
                    line = sub.get(timeout=2)
                except queue.Empty:
                    if time.monotonic() - last_ping >= 15:
                        try:
                            self.wfile.write(b": keepalive\n\n")
                            self.wfile.flush()
                            last_ping = time.monotonic()
                        except (BrokenPipeError, ConnectionResetError, OSError):
                            return
                    continue
                if line is None:
                    break
                if not self._sse({"type": "line", "line": line}):
                    return
        finally:
            job.unsubscribe(sub)
        with job.lock:
            status = job.status
            exit_code = job.exit_code
        self._sse({"type": "done", "status": status, "exit_code": exit_code}, "done")

    def _logs_stream(self, query):
        service = (query.get("service") or ["balancer"])[0]
        if service not in COMPOSE_SERVICES:
            return self._error(400, "unknown service")
        try:
            tail = max(10, min(2000, int((query.get("tail") or ["200"])[0])))
        except ValueError:
            tail = 200
        if not shutil.which("docker"):
            return self._error(503, "docker not installed")
        cmd = compose("logs", "-f", "--no-color", "--tail", str(tail), service)
        self._sse_start()
        proc = None
        lines: queue.Queue = queue.Queue()
        try:
            proc = subprocess.Popen(cmd, cwd=ROOT, env=compose_env(),
                                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                    text=True, bufsize=1, start_new_session=True)
            self._sse({"type": "line", "line": f"$ {' '.join(cmd)}"})
            assert proc.stdout is not None
            def pump():
                try:
                    for line in proc.stdout:
                        lines.put(line.rstrip("\n"))
                finally:
                    lines.put(None)
            threading.Thread(target=pump, daemon=True).start()
            last_ping = time.monotonic()
            while True:
                if self._client_gone():
                    break
                try:
                    line = lines.get(timeout=2)
                except queue.Empty:
                    if time.monotonic() - last_ping >= 15:
                        try:
                            self.wfile.write(b": keepalive\n\n")
                            self.wfile.flush()
                            last_ping = time.monotonic()
                        except (BrokenPipeError, ConnectionResetError, OSError):
                            break
                    continue
                if line is None:
                    break
                if not self._sse({"type": "line", "line": line}):
                    break
        except Exception as exc:
            self._sse({"type": "line", "line": f"[error] {exc.__class__.__name__}: {exc}"})
        finally:
            if proc and proc.poll() is None:
                try:
                    os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
                except Exception:
                    try:
                        proc.terminate()
                    except Exception:
                        pass
            self._sse({"type": "done"}, "done")

    # -- static files -------------------------------------------------------

    def _serve_static(self, rel: str):
        rel = unquote(rel).lstrip("/")
        target = os.path.realpath(os.path.join(STATIC_DIR, rel))
        root = os.path.realpath(STATIC_DIR)
        try:
            if os.path.commonpath([root, target]) != root:
                return self._error(403, "forbidden")
        except ValueError:
            return self._error(403, "forbidden")
        if not os.path.isfile(target):
            return self._error(404, "not found")
        ctype = mimetypes.guess_type(target)[0] or "application/octet-stream"
        if ctype.startswith("text/") or ctype in ("application/javascript", "application/json"):
            ctype += "; charset=utf-8"
        try:
            with open(target, "rb") as fh:
                body = fh.read()
        except Exception as exc:
            return self._error(500, str(exc))
        extra = {}
        if rel != "index.html":
            extra["Cache-Control"] = "public, max-age=60"
        self._send(200, body, ctype, extra)

    def _serve_file(self, target: str):
        ctype = mimetypes.guess_type(target)[0] or "application/octet-stream"
        try:
            with open(target, "rb") as fh:
                body = fh.read()
        except Exception as exc:
            return self._error(500, str(exc))
        disposition = "inline" if ctype == "application/pdf" else "attachment"
        extra = {
            "Content-Disposition": f'{disposition}; filename="{os.path.basename(target)}"',
        }
        self._send(200, body, ctype, extra)


class Server(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def main(argv=None):
    parser = argparse.ArgumentParser(description=NAME)
    parser.add_argument("--host", default=os.environ.get("DASH_HOST", "127.0.0.1"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("DASH_PORT", "8765")))
    parser.add_argument("--token", default="", help="require this token for API access")
    args = parser.parse_args(argv)

    load_config()
    if args.token:
        CONFIG["auth_token"] = args.token
    os.makedirs(STATIC_DIR, exist_ok=True)

    server = Server((args.host, args.port), Handler)
    url = f"http://{args.host}:{args.port}/"
    print(f"{NAME} v{VERSION}")
    print(f"  root:    {ROOT}")
    print(f"  lb:      {CONFIG.get('lb_url')}")
    print(f"  project: {CONFIG.get('compose_project')}")
    print(f"  url:     {url}")
    if auth_token():
        print("  auth:    token required")
    print("  stop:    Ctrl+C")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nshutting down")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
