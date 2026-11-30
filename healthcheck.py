"""Container healthcheck: healthy only when the service really works.

- the RabbitMQ consumer wrote its heartbeat recently (it stops while it is not
  connected), unless the service runs the API only;
- the HTTP API answers /health, unless the service runs a consumer only.

Exit code 0 = healthy. Mode comes from NOTIFY_MODE (all | api | consumer |
inapp | external), the same value as the command argument of main.py.
"""

import os
import pathlib
import sys
import time
import urllib.request

from config import settings


def consumer_ok() -> bool:
    try:
        beat = float(pathlib.Path(settings.HEARTBEAT_FILE).read_text())
    except (OSError, ValueError):
        return False
    return time.time() - beat < settings.HEARTBEAT_MAX_AGE


def api_ok() -> bool:
    try:
        with urllib.request.urlopen(
            f"http://127.0.0.1:{settings.API_PORT}/health", timeout=5
        ) as r:
            return r.status == 200
    except OSError:
        return False


def main() -> int:
    mode = os.environ.get("NOTIFY_MODE", "all")
    checks = []
    if mode != "api":
        checks.append(("consumer", consumer_ok()))
    if mode in ("all", "api"):
        checks.append(("api", api_ok()))
    bad = [name for name, ok in checks if not ok]
    if bad:
        print("unhealthy:", ", ".join(bad))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
