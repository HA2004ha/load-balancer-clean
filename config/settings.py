"""Load environment settings and CLI overrides with repository-relative TLS paths."""
import os
from dataclasses import dataclass, field

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _env(key, default):
    val = os.environ.get(key)
    return default if val is None or val == "" else val


def _env_int(key, default):
    return int(_env(key, default))


def _env_float(key, default):
    return float(_env(key, default))


def _env_bool(key, default=False):
    return str(_env(key, "1" if default else "0")).lower() in ("1", "true", "yes", "on")


def _resolve(path):
    return path if os.path.isabs(path) else os.path.join(REPO_ROOT, path)


def parse_backend_spec(spec: str):
    """'host:port,host:port' -> [(host, port), ...]"""
    out = []
    for item in str(spec).split(","):
        item = item.strip()
        if not item:
            continue
        host, _, port = item.rpartition(":")
        if not host:
            raise ValueError(f"invalid backend spec '{item}', expected host:port")
        out.append((host, int(port)))
    return out


@dataclass
class Settings:
    host: str = "0.0.0.0"
    port: int = 8080
    backends: list = field(default_factory=list)
    workers: int = 1
    mode: str = "l7"
    algorithm: str = "least_latency"

    tls_cert: str = ""
    tls_key: str = ""

    redis_url: str = "redis://127.0.0.1:6379/0"
    cache_enabled: bool = True
    cache_ttl: int = 30

    health_interval: float = 1.0
    health_timeout: float = 1.0
    health_probe_path: str = ""
    fail_threshold: int = 3
    recover_after_successes: int = 2
    cooldown_seconds: float = 5.0

    rate_limit_rps: int = 0
    rate_limit_burst: int = 0
    max_inflight: int = 2000
    idle_timeout: float = 15.0

    pg_primary_dsn: str = ""
    pg_replica_dsns: list = field(default_factory=list)
    pg_report_dsn: str = ""

    @property
    def tls_enabled(self) -> bool:
        return bool(self.tls_cert and self.tls_key
                    and os.path.exists(self.tls_cert) and os.path.exists(self.tls_key))

    @property
    def rate_limit_per_second(self) -> int:
        """Return the per-client request rate limit; zero disables limiting."""
        return self.rate_limit_rps


def load_settings(argv=None) -> Settings:
    """Load defaults and environment values, then apply supported CLI overrides."""
    argv = list(argv) if argv else []
    default_cert = _resolve("deploy/tls/cert.pem")
    default_key = _resolve("deploy/tls/key.pem")

    s = Settings(
        host=_env("LB_HOST", "0.0.0.0"),
        port=_env_int("LB_PORT", 8443),
        backends=parse_backend_spec(
            _env("LB_BACKENDS", "127.0.0.1:9001,127.0.0.1:9002")),
        workers=_env_int("LB_WORKERS", os.cpu_count() or 1),
        mode=str(_env("LB_MODE", "l7")).lower(),
        algorithm=str(_env("LB_ALGORITHM", "least_latency")).lower(),
        tls_cert=_resolve(_env("TLS_CERT", default_cert)),
        tls_key=_resolve(_env("TLS_KEY", default_key)),
        redis_url=_env("REDIS_URL", "redis://127.0.0.1:6379/0"),
        cache_enabled=_env_bool("LB_USE_CACHE", True),
        cache_ttl=_env_int("LB_CACHE_TTL", 30),
        health_interval=_env_float("LB_HEALTH_INTERVAL", 1.0),
        health_timeout=_env_float("LB_HEALTH_TIMEOUT", 1.0),
        health_probe_path=_env("LB_HEALTH_PATH", ""),
        fail_threshold=_env_int("LB_FAIL_THRESHOLD", 3),
        recover_after_successes=_env_int("LB_RECOVER_SUCCESSES", 2),
        cooldown_seconds=_env_float("LB_COOLDOWN", 5.0),
        rate_limit_rps=_env_int("LB_RATE_LIMIT_RPS", 0),
        rate_limit_burst=_env_int("LB_RATE_LIMIT_BURST", 0),
        max_inflight=_env_int("LB_MAX_INFLIGHT", 2000),
        idle_timeout=_env_float("LB_IDLE_TIMEOUT", 15.0),
        pg_primary_dsn=_env("PG_PRIMARY_DSN", ""),
        pg_replica_dsns=[x for x in _env("PG_REPLICA_DSNS", "").split(",") if x.strip()],
        pg_report_dsn=_env("PG_REPORT_DSN", ""),
    )

    if argv and argv[0].isdigit():
        s.workers = int(argv[0])
    if "--no-cache" in argv:
        s.cache_enabled = False
    if "--cache" in argv:
        s.cache_enabled = True
    if "--l4" in argv:
        s.mode = "l4"
    if "--l7" in argv:
        s.mode = "l7"
    if "--no-tls" in argv:
        s.tls_cert = s.tls_key = ""
    if s.mode not in ("l4", "l7"):
        raise ValueError(f"LB_MODE must be 'l4' or 'l7', got {s.mode!r}")
    return s
