import ssl
import sys
import urllib.request

url = "https://localhost:8443/_lb/health"
ctx = ssl._create_unverified_context()
try:
    with urllib.request.urlopen(url, context=ctx, timeout=3) as r:
        sys.exit(0 if r.status == 200 else 1)
except Exception as exc:
    print(exc, file=sys.stderr)
    sys.exit(1)
