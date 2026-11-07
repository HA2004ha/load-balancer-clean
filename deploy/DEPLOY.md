# Manual server deployment

This describes installing the proxy as a separate Linux service. It is a prototype deployment, not a production-readiness certification. Prefer the disposable Compose stack for demonstrations.

## Required layout

- Repository at `/opt/lb_project`.
- Python virtual environment at `/opt/lb_project/venv` with `requirements.txt` installed.
- Dedicated `lbuser` account and group.
- Readable certificate and key at `/etc/lb/tls/cert.pem` and `/etc/lb/tls/key.pem`.
- Existing Redis and backend application services reachable from the proxy.
- `/var/log/lb_project` must exist for the supplied systemd writable-path restriction.

The sample unit is [lb-balancer.service](systemd/lb-balancer.service). Review its user, paths, environment, backend addresses and network binding before installing it. It does not launch application servers or PostgreSQL.

After provisioning those prerequisites:

```bash
sudo cp deploy/systemd/lb-balancer.service /etc/systemd/system/lb-balancer.service
sudo systemctl daemon-reload
sudo systemctl enable --now lb-balancer
sudo systemctl status lb-balancer
sudo journalctl -u lb-balancer -n 80 --no-pager
```

These commands change host services; do not execute them merely to run unit tests. The example uses four worker processes and port 8443. Missing configured TLS files stop startup rather than silently enabling plaintext.

## Integrating an application

1. Run two or more compatible instances of the existing backend.
2. Configure `LB_BACKENDS` to their reachable addresses and set the correct health endpoint.
3. Start with `LB_USE_CACHE=0`; confirm reads, writes, authentication, sessions and errors pass through correctly.
4. Use shared persistent application state rather than per-process memory.
5. Define cache rules and invalidation requirements for the actual application before enabling caching.
6. Integrate `DBRouter` in Python application data-access code only if its heuristic SQL routing and consistency limitations are acceptable. Setting PostgreSQL environment values on the proxy does not integrate another application's queries.

Protect administrative endpoints and internal services. Supply trusted TLS, a trusted-client identity policy, monitoring, backups and a recovery plan. A single machine remains a single failure domain. This implementation is not a drop-in ingress controller, database failover manager or transparent SQL proxy.

## Repository placement

The reusable proxy code can live in its own repository and be deployed as a versioned container. Application-specific deployment manifests may live alongside application code under `infra/` or `deploy/`; shared organization infrastructure can live in a separate infrastructure repository. Real keys, environment secrets, volumes and generated reports do not belong in public source control.
