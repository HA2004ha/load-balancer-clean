# Async Load Balancer

A Python load-balancing prototype with TCP forwarding, an HTTP proxy, Redis response caching, rate limiting, health probes, and a PostgreSQL-routing example application.

This is a learning and integration project, not a hardened replacement for Nginx, HAProxy, or a managed load balancer. Keep the demonstration stack on a trusted local network.

## Architecture

```text
client -> TLS listener -> HTTP proxy -> backend application instances
                            |                   |
                            v                   v
                           Redis           DBRouter (in the app)
                                                |
                                      PostgreSQL primary / replica
```

The proxy runs as a separate service in front of applications. It does not automatically intercept their SQL. The sample application explicitly calls `DBRouter`; another application must integrate database routing separately.

- `core/prod_balancer.py`: supervised worker processes, TLS, Redis statistics.
- `core/balancer.py`: backend selection and asynchronous TCP forwarding.
- `core/http_proxy.py`: HTTP framing, connection reuse, cache and admission control.
- `core/raw_socket_proxy.py`: separate selectors-based TCP implementation.
- `core/throttle.py`: Redis token buckets, local concurrency guard, circuit breakers.
- `cache/redis_cache.py`: fixed-TTL response cache, request coalescing, invalidation.
- `health/health_check.py`: periodic TCP or HTTP health probes.
- `routing/db_router.py`: SQL classification and asyncpg pool selection.
- `services/user_api.py`: sample application with explicit database integration.
- `config/settings.py`: environment settings and CLI overrides.
- `run_demo.py`: local subprocess launcher.
- `tests/`: unit/integration tests, synthetic backends, stack verification and benchmarks.
- `docker/`, `deploy/`: container and systemd deployment assets.

## Local Docker stack

Requires Docker Engine, Docker Compose v2+ and OpenSSL. The default stack binds published ports to loopback only. Check ports 8443, 6380, 5442 and 5443 are available.

```bash
cp .env.example .env
openssl req -x509 -newkey rsa:2048 -nodes -days 30 \
  -keyout deploy/tls/key.pem -out deploy/tls/cert.pem \
  -subj '/CN=localhost' -addext 'subjectAltName=DNS:localhost,IP:127.0.0.1'
docker compose up -d --build --wait
curl -sk https://127.0.0.1:8443/api/echo
curl -sk https://127.0.0.1:8443/_lb/stats
curl -sk https://127.0.0.1:8443/api/meta
```

Do not overwrite an existing certificate without checking its use. Certificates and `.env` are ignored by Git. The key is mounted read-only into the balancer, never copied into its image. Example database credentials are only for this disposable local stack. Real deployments need separate secrets and a trusted certificate; `curl -k` is only for local self-signed testing.

`/api/meta` must report `asyncpg` to prove the example uses PostgreSQL. An `in-memory fallback` result means database initialization failed; each backend then has its own nonpersistent data.

```bash
docker compose stop
docker compose start
```

Stopping preserves database volumes. Do not remove volumes containing data you need. See [Docker guide](docker/DOCKER.md) and [server deployment](deploy/DEPLOY.md).

## Local Python execution

Linux with Python 3.12+ and `SO_REUSEPORT` support is the intended environment.

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
```

Provide a dedicated Redis instance, then run a small local demo without TLS:

```bash
REDIS_URL=redis://127.0.0.1:6391/0 .venv/bin/python run_demo.py --no-tls --workers 2
```

Start Redis on that port separately, or change the URL to an explicitly designated demo instance. The demo launches backends on ports 9001–9003. Without database environment variables the sample uses per-process memory; this does not demonstrate replication.

For your own running backends, start only the proxy:

```bash
LB_HOST=127.0.0.1 LB_PORT=8080 LB_WORKERS=2 \
LB_BACKENDS=127.0.0.1:8001,127.0.0.1:8002 \
LB_USE_CACHE=0 REDIS_URL=redis://127.0.0.1:6391/0 \
.venv/bin/python core/prod_balancer.py --no-tls
```

Disable caching first when integrating a new API. Assess authentication, session storage, cache policy, large uploads, streaming, and protocol compatibility before enabling it. This example is HTTP inside a trusted network, not a public deployment prescription.

## Control room dashboard

`dashboard/` contains a local, dependency-free web UI for the same commands:
live `/_lb/stats`, Docker Compose health and logs, pytest / stack verification /
benchmark jobs with streaming output, a request playground and the Persian
project reports. It binds to `127.0.0.1` by default.

```bash
python3 dashboard/server.py
# open http://127.0.0.1:8765/
```

See [dashboard/README_FA.md](dashboard/README_FA.md) for the feature list,
security notes and API. The dashboard can run Docker and tests, so do not expose
it beyond a trusted local machine without a token and an outer TLS proxy.

## Configuration

CLI overrides environment values. Run `core/prod_balancer.py [workers] [--l4|--l7] [--cache|--no-cache] [--no-tls]`.

| Variable | Default | Meaning |
|---|---|---|
| `LB_HOST`, `LB_PORT` | `0.0.0.0`, `8443` | Listener address |
| `LB_BACKENDS` | `127.0.0.1:9001,127.0.0.1:9002` | Comma-separated backend addresses |
| `LB_WORKERS` | CPU count | Worker processes; start small |
| `LB_MODE` | `l7` | `l4` forwards TCP; `l7` enables HTTP features |
| `LB_ALGORITHM` | `least_latency` | `round_robin`, `least_latency`, `p2c` |
| `TLS_CERT`, `TLS_KEY` | `deploy/tls/*.pem` | Relative to repository root; missing configured files fail startup |
| `REDIS_URL` | `redis://127.0.0.1:6379/0` | Cache, distributed rate limit and worker snapshots |
| `LB_USE_CACHE`, `LB_CACHE_TTL` | `1`, `30` | Cache enabled and TTL in seconds |
| `LB_HEALTH_PATH` | empty | Empty probes TCP; `/healthz` checks HTTP |
| `LB_HEALTH_INTERVAL`, `LB_HEALTH_TIMEOUT` | `1`, `1` | Probe interval and timeout in seconds |
| `LB_FAIL_THRESHOLD`, `LB_RECOVER_SUCCESSES` | `3`, `2` | Failure and recovery thresholds |
| `LB_COOLDOWN` | `5` | Circuit-breaker cooldown seconds |
| `LB_RATE_LIMIT_RPS`, `LB_RATE_LIMIT_BURST` | `0`, `0` | Per-IP token-bucket rate; zero rate disables it |
| `LB_MAX_INFLIGHT` | `2000` | Per-worker simultaneous-request ceiling |
| `LB_IDLE_TIMEOUT` | `15` | Idle client timeout seconds |
| `PG_PRIMARY_DSN`, `PG_REPLICA_DSNS`, `PG_REPORT_DSN` | empty | Used by the sample application's database router |

Compose sets explicit values, including 8 workers and HTTP health probes; these can differ from Python defaults. The Compose report pool uses the same physical replica as ordinary reads.

## Tests and measurement

**Use a disposable Redis instance: integration tests and benchmarks call `FLUSHDB`. Never point them at application or shared Redis data.**

In a separate terminal:

```bash
redis-server --bind 127.0.0.1 --port 6391 --save '' --appendonly no
```

Then:

```bash
REDIS_URL=redis://127.0.0.1:6391/0 .venv/bin/python -m pytest -q -ra
```

The stack verifier requires the disposable Compose stack running. It inserts sample rows and stops/starts `backend-b`:

```bash
.venv/bin/python tests/verify_stack.py
```

If the stack uses a custom Compose project name, set the same `COMPOSE_PROJECT_NAME` for the verifier. Do not point this script at a real service.

The benchmark starts its own local processes, requires `wrk`, Redis and local TLS files, and needs ports 9201–9204 plus a free listener port:

```bash
LB_PORT=9443 REDIS_URL=redis://127.0.0.1:6391/0 \
.venv/bin/python tests/benchmark.py --quick
```

Throughput depends on hardware and load; no historical benchmark is a capacity guarantee. Inspect HTTP and socket errors alongside requests per second.

## Operational boundaries

- A single balancer host remains a single point of failure; multiple workers are not multi-host high availability.
- HTTP/2, HTTP/3, WebSocket tunneling, streaming responses and general-purpose reverse-proxy compliance are outside the supported scope.
- Administrative `/_lb/` endpoints have no authentication. Restrict access at the network or an outer proxy.
- IP rate limiting and forwarded-client identity are not a trusted-proxy implementation.
- Cache TTL is configured locally, not a complete implementation of HTTP freshness/revalidation. Response variants outside the supported header set are not cached. Review routes and side effects before enabling caching.
- Coalescing is process-local. Independent deployments should use separate Redis instances/databases because key namespaces and statistics are shared.
- Database SQL classification is heuristic, not a PostgreSQL parser or transaction-aware connection proxy.
- Read-your-own-writes pinning is a short, process-local approximation, not a guarantee across application replicas or cached reads.
- Replica lag measures received versus replayed WAL, not total distance from the primary. Heavy-report routing does not provide comprehensive lag/failure handling.
- PostgreSQL replica promotion and automatic primary failover are not implemented.
- Sample application containers do not implement graceful SIGTERM shutdown; Docker may force-stop them after its timeout. They are not production lifecycle examples.
- Replacing production ingress requires security review, realistic workload tests and operational hardening beyond this prototype.
