# Worker Notify - Notification Microservice

Sends the notifications of the Task Manager AI system (in-app, Telegram, email).
It owns its data: the notifications live in **its own PostgreSQL database**,
whose schema it migrates itself (Alembic).

## Architecture
1. Consumes events from **RabbitMQ** (published by `portal-api`, exchange `task_manager`).
2. Delivers them: in-app (its database + Redis pub/sub for the WebSocket), Telegram Bot API, SMTP.
3. Serves a small internal HTTP API (port 8002, `X-Internal-Token` = `INTERNAL_API_TOKEN`)
   that portal-api uses to read notifications, send ready-made emails
   (password reset) and delete the notifications of a deleted user or project.

### Delivery is not lost
A message is acknowledged only once every channel was delivered, or the failed
channels were handed on:
- a temporary failure (network, server busy, database down) waits in
  `<queue>.retry.1/2/3` (`RETRY_DELAYS`, default 10 s, 60 s, 5 min) and comes back;
- a permanent failure (bad SMTP credentials, unknown Telegram chat), the last
  retry, or a message that cannot be read goes to `<queue>.dead`, with the
  reason in the `x-reason` header, for an operator to look at.
Only the failed channels are retried. In-app notifications are de-duplicated for
`NOTIFICATION_DEDUP_TTL` seconds on event + user + entity + content, and a
notification that could not be saved is not counted as sent.

### Health
`healthcheck.py` (the Docker `HEALTHCHECK`) is healthy only when the consumer is
connected to RabbitMQ (it writes a heartbeat file every `HEARTBEAT_SECONDS`) and
the HTTP API answers. `NOTIFY_MODE` (all, api, consumer, inapp, external) says
which parts run.

### Production guard
With `ENVIRONMENT=production` the service refuses to start without an
`INTERNAL_API_TOKEN` of at least 24 characters.

## Setup (local development)

Requirements: Python 3.11, RabbitMQ, Redis and PostgreSQL (for example the ones of
portal-api's compose).

`.env`:
```env
# its own database: created on the first start if the user may create databases
DATABASE_URL=postgresql+asyncpg://taskmanager:taskmanager_dev@localhost:5432/taskmanager_notify
REDIS_URL=redis://localhost:6379/0
RABBITMQ_URL=amqp://taskmanager:taskmanager_dev@localhost:5672/
TELEGRAM_BOT_TOKEN=
```

```bash
make install
make dev        # migrates the database, then runs the consumer + API
python -m pytest -q tests
```

### Moving existing notifications
Notifications used to live in portal-api's database. To copy them once into this
service's database (safe to run again; the source is only read):
```bash
python -m scripts.copy_legacy_notifications postgresql+asyncpg://user:pass@host:5432/taskmanager
```

## CI / deployment
GitHub Actions (`.github/workflows/ci.yml`): Lint, Format, Modules import, Tests
and Security; the image (`ghcr.io/thien100504/tm-worker.notify`) is built for
amd64 and arm64 on native runners once they pass, and tagged on `main` and on
version tags.

## License

[MIT](LICENSE) © 2026 Võ Minh Thiện
