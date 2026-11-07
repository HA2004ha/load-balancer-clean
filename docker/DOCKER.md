# Docker deployment

Use the repository [quick start](../README.md#local-docker-stack) to create a local certificate and start the stack. Python images use Python 3.12; databases use PostgreSQL 16 and Redis 7.

## Services

| Service | Purpose | Published host port |
|---|---|---|
| redis | Cache, rate limiting, worker statistics | 127.0.0.1:6380 |
| postgres-primary | Writes and replication source | 127.0.0.1:5442 |
| postgres-replica | Streaming standby, ordinary and report reads | 127.0.0.1:5443 |
| backend-a/b/c | Example API instances with different delays | None |
| balancer | TLS proxy with eight workers | 127.0.0.1:8443 |
| loadtest | Optional wrk client, tools profile | None |

The replica waits for a healthy primary. Applications wait for both databases, preventing startup during standby initialization. The proxy waits for Redis and started application containers. Its health endpoint checks backend availability; inspect `/api/meta` separately for database connectivity.

```bash
docker compose ps
docker compose logs --tail=80 balancer backend-a postgres-replica
curl -sk https://127.0.0.1:8443/api/meta
curl -sk https://127.0.0.1:8443/_lb/stats
```

Expected database marker: `asyncpg`. A healthy proxy alone does not prove database routing.

## Isolated test stacks

```bash
docker compose -p lb_review up -d --build --wait
COMPOSE_PROJECT_NAME=lb_review .venv/bin/python tests/verify_stack.py
docker compose -p lb_review stop
```

Project names isolate networks and volumes, not host ports. Do not run a second stack on the same published ports. The verifier inserts rows and temporarily stops a backend, so use only disposable data. Stopping preserves volumes for inspection.

## Throttling demonstration

On the default local stack:

```bash
docker compose -f docker-compose.yml -f docker/throttle-profile.yml up -d balancer
wrk -t2 -c20 -d3s https://127.0.0.1:8443/api/echo
curl -sk https://127.0.0.1:8443/_lb/stats
docker compose up -d balancer
```

Rejected traffic appears as HTTP 429 or 503. Requests per second is not the same as accepted requests per second. Always use the same project name for all commands when overriding the default.

## Security and persistence

- Do not publish the database/Redis ports externally or use sample credentials outside this stack.
- TLS keys are local, ignored and mounted read-only. Regenerate a test certificate only after checking existing files.
- Changing PostgreSQL environment passwords does not update an already initialized database volume.
- PostgreSQL volumes survive stop/restart. Never use `down -v` on data that must be retained.
- The report pool and ordinary replica share one PostgreSQL container here; this is not three independent database hosts.
- The optional load-test image needs network access during build and is not required for normal execution.
