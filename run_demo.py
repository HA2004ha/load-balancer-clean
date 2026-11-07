"""Launch three local sample services and the load balancer without Docker."""
import argparse
import os
import signal
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.abspath(__file__))
PY = sys.executable

BACKENDS = [("1", 9001, 5), ("2", 9002, 25), ("3", 9003, 120)]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=8443)
    ap.add_argument("--workers", type=int, default=os.cpu_count() or 2)
    ap.add_argument("--l4", action="store_true", help="L4 only (no caching or throttling)")
    ap.add_argument("--no-tls", action="store_true")
    ap.add_argument("--rate-limit", type=int, default=0, help="Maximum requests per second per IP")
    ap.add_argument("--backend-delay", type=int, default=None,
                    help="Use the same delay in milliseconds for every backend")
    args = ap.parse_args()

    env = dict(os.environ)
    env.update({
        "LB_HOST": "127.0.0.1",
        "LB_PORT": str(args.port),
        "LB_WORKERS": str(args.workers),
        "LB_MODE": "l4" if args.l4 else "l7",
        "LB_BACKENDS": ",".join(f"127.0.0.1:{p}" for _, p, _ in BACKENDS),
        "REDIS_URL": env.get("REDIS_URL", "redis://127.0.0.1:6379/0"),
        "LB_USE_CACHE": "0" if args.l4 else "1",
        "LB_RATE_LIMIT_RPS": str(args.rate_limit),
    })
    lb_command = [PY, "core/prod_balancer.py"]
    if args.no_tls:
        lb_command.append("--no-tls")

    procs = []

    def cleanup():
        for p in procs:
            if p.poll() is None:
                p.terminate()
        for p in procs:
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()

    def shutdown(*_):
        print("\nstopping...", flush=True)
        cleanup()
        sys.exit(0)

    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)

    for tag, port, delay in BACKENDS:
        d = delay if args.backend_delay is None else args.backend_delay
        procs.append(subprocess.Popen(
            [PY, "services/user_api.py", str(port), tag, str(d)], cwd=ROOT, env=env))
        print(f"  microservice {tag} -> :{port} (delay {d}ms)")
    time.sleep(1.2)

    print(f"  load balancer   -> "
          f"{'http' if args.no_tls else 'https'}://127.0.0.1:{args.port}"
          f"  ({args.workers} worker, mode={env['LB_MODE']})")
    lb = subprocess.Popen(lb_command, cwd=ROOT, env=env)
    procs.append(lb)

    scheme = "http" if args.no_tls else "https"
    time.sleep(1.5)
    print(f"""
demo commands:
  curl -sk {scheme}://127.0.0.1:{args.port}/api/echo -H 'Connection: close'
  curl -sk {scheme}://127.0.0.1:{args.port}/_lb/stats -H 'Connection: close'
  curl -sk {scheme}://127.0.0.1:{args.port}/api/whoami -H 'Authorization: Bearer alice'
  wrk -t8 -c200 -d10s {scheme}://127.0.0.1:{args.port}/api/echo
""", flush=True)
    try:
        return lb.wait()
    finally:
        cleanup()


if __name__ == "__main__":
    sys.exit(main())
