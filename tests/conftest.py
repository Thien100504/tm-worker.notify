"""Test settings: nothing here talks to RabbitMQ, Postgres or Redis."""

import os
import sys
from pathlib import Path

os.environ.setdefault("ENVIRONMENT", "test")
os.environ.setdefault("INTERNAL_API_TOKEN", "test-internal-token-123456")
os.environ.setdefault("HEARTBEAT_FILE", str(Path(__file__).with_name(".heartbeat")))

# the service's modules are top-level (config, api, senders...)
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
