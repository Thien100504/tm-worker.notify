"""
Notification Consumer

Consumes messages from RabbitMQ notification_queue and routes them
to the appropriate senders based on the event type.

Message format:
{
    "event": "task.assigned",
    "user_id": "uuid",
    "data": { ... },
    "channels": ["inapp", "email", "telegram"],  // optional override
    "telegram_chat_id": "123456",                 // if telegram channel
    "email": "user@example.com"                   // if email channel
}
"""

import json
import logging
import pathlib
import threading
import time
from typing import Any

import pika
import pika.exceptions
from pika.adapters.blocking_connection import BlockingChannel
from pika.spec import Basic, BasicProperties

from config import settings
from logging_config import correlation_id_var
from senders.inapp_sender import InAppSender
from senders.email_sender import EmailSender
from senders.errors import DeliveryError
from senders.telegram_sender import TelegramSender

logger = logging.getLogger(__name__)

# ─────────────────────────────────────────────
# Event → Channel Mapping
# Defines which channels each event type uses by default
# ─────────────────────────────────────────────
NOTIFICATION_EVENTS: dict[str, list[str]] = {
    # Task events
    "task.assigned": ["inapp", "email", "telegram"],
    "task.updated": ["inapp", "telegram"],
    "task.completed": ["inapp", "email", "telegram"],
    "task.overdue": ["inapp", "email", "telegram"],
    "task.commented": ["inapp", "telegram"],
    "task.due_soon": ["inapp", "telegram"],
    # Sprint events (General channel — no user_id, telegram only)
    "sprint.started": ["telegram"],
    "sprint.completed": ["telegram"],
    "sprint.reopened": ["telegram"],
    # Project events
    "project.member_added": ["inapp", "email"],
    "project.member_removed": ["inapp", "email"],
    # AI events
    "ai.suggestion_ready": ["inapp"],
    "ai.analysis_complete": ["inapp"],
    # Automation events
    "automation.rule_triggered": ["inapp"],
    "automation.rule_failed": ["inapp", "email"],
    # Direct notifications (from portal-api via RabbitMQ)
    "notification.direct": ["inapp"],
    # System events
    "system.announcement": ["inapp", "email", "telegram"],
    "system.maintenance": ["inapp", "email"],
}


def with_display_fields(message: dict[str, Any]) -> dict[str, Any]:
    """
    portal-api publishes i18n keys and params (title_params, message_params), while the
    Telegram and email senders need plain title/message/url fields. Fill them in.
    """
    out = dict(message)
    title_params = out.get("title_params") or {}
    message_params = out.get("message_params") or {}
    out.setdefault(
        "title",
        title_params.get("title") or title_params.get("name") or out.get("event", ""),
    )
    actor = message_params.get("actor") or title_params.get("actor")
    if "message" not in out and actor:
        out["message"] = f"By {actor}"
    if "url" not in out and out.get("project_id"):
        url = f"{settings.FRONTEND_URL.rstrip('/')}/projects/{out['project_id']}"
        if out.get("task_id"):
            url += f"/kanban?taskId={out['task_id']}"
        out["url"] = url
    return out


class NotificationConsumer:
    """RabbitMQ consumer for notification events."""

    def __init__(self, queue_name: str, allowed_channels: list[str]):
        self._connection: pika.BlockingConnection | None = None
        self._channel: BlockingChannel | None = None

        self.queue_name = queue_name
        self._stopping = False
        self._wake = threading.Event()  # interrupts the reconnect wait on stop()
        self.allowed_channels = allowed_channels

        # Lazy initialize senders
        self._sender_map = {}
        if "inapp" in allowed_channels:
            self._sender_map["inapp"] = InAppSender()
        if "email" in allowed_channels:
            self._sender_map["email"] = EmailSender()
        if "telegram" in allowed_channels:
            self._sender_map["telegram"] = TelegramSender()

    def _connect(self) -> None:
        """Establish connection to RabbitMQ."""
        # Never log the URL itself: it contains the password
        logger.info(
            "Connecting to RabbitMQ at %s", settings.RABBITMQ_URL.split("@")[-1]
        )

        parameters = pika.URLParameters(settings.RABBITMQ_URL)
        parameters.heartbeat = 600
        parameters.blocked_connection_timeout = 300

        self._connection = pika.BlockingConnection(parameters)
        self._channel = self._connection.channel()

        # Declare exchange and queue
        self._channel.exchange_declare(
            exchange=settings.NOTIFICATION_EXCHANGE,
            exchange_type="topic",
            durable=True,
        )
        self._channel.queue_declare(
            queue=self.queue_name,
            durable=True,
        )
        # Bind queue to multiple topics
        routing_keys = [
            "task.#",
            "sprint.#",
            "project.#",
            "ai.#",
            "automation.#",
            "system.#",
            "notification.#",
        ]
        for rk in routing_keys:
            self._channel.queue_bind(
                queue=self.queue_name,
                exchange=settings.NOTIFICATION_EXCHANGE,
                routing_key=rk,
            )

        # Delivery that failed is not lost: it waits in a retry queue and comes back
        # to the main queue when its TTL expires (dead-lettered through the default
        # exchange); after the last retry, or a permanent failure, it is kept in
        # the dead-letter queue. The main queue itself is declared as before, so an
        # existing queue does not change (RabbitMQ refuses changed arguments).
        for name, delay in self._retry_queues():
            self._channel.queue_declare(
                queue=name,
                durable=True,
                arguments={
                    "x-message-ttl": delay * 1000,
                    "x-dead-letter-exchange": "",
                    "x-dead-letter-routing-key": self.queue_name,
                },
            )
        self._channel.queue_declare(queue=self.dead_queue, durable=True)

        # Fair dispatch - prefetch 1 message at a time
        self._channel.basic_qos(prefetch_count=1)

        logger.info("Connected to RabbitMQ successfully.")

    def _retry_queues(self) -> list[tuple[str, int]]:
        return [
            (f"{self.queue_name}.retry.{i + 1}", delay)
            for i, delay in enumerate(settings.RETRY_DELAYS)
        ]

    @property
    def dead_queue(self) -> str:
        return f"{self.queue_name}.dead"

    def _republish(
        self, queue: str, body: dict[str, Any], headers: dict[str, Any]
    ) -> None:
        self._channel.basic_publish(
            exchange="",
            routing_key=queue,
            body=json.dumps(body, default=str).encode(),
            properties=BasicProperties(
                delivery_mode=2,  # persistent
                content_type="application/json",
                headers=headers,
            ),
        )

    def _deliver(
        self, message: dict[str, Any], channels: list[str]
    ) -> dict[str, DeliveryError]:
        """Send on each channel; return the channels that failed and why."""
        failed: dict[str, DeliveryError] = {}
        for channel_name in channels:
            sender = self._sender_map.get(channel_name)
            if sender is None:
                logger.warning("Unknown channel '%s'", channel_name)
                continue
            external = channel_name in ("email", "telegram")
            try:
                sent = sender.send(
                    with_display_fields(message) if external else message
                )
                # False: the sender had nothing to do (no token or SMTP host, no
                # chat id or address, a duplicate); logging "Sent" hid that
                logger.info(
                    "%s %s notification for event: %s",
                    "Skipped" if sent is False else "Sent",
                    channel_name,
                    message.get("event"),
                )
                continue
            except DeliveryError as e:
                failed[channel_name] = e
            except Exception as e:  # unexpected: treat as temporary
                failed[channel_name] = DeliveryError(type(e).__name__)
            logger.error(
                "Failed to send %s notification for event %s: %s%s",
                channel_name,
                message.get("event"),
                failed[channel_name],
                " (permanent)" if failed[channel_name].permanent else "",
            )
        return failed

    def _on_message(
        self,
        channel: BlockingChannel,
        method: Basic.Deliver,
        properties: BasicProperties,
        body: bytes,
    ) -> None:
        """Handle one notification. It is acknowledged only once every channel was
        sent, or its failed channels were handed to a retry / dead-letter queue."""
        headers = dict(properties.headers or {})
        try:
            message: dict[str, Any] = json.loads(body)
        except (json.JSONDecodeError, UnicodeDecodeError):
            logger.error("Invalid JSON in message body: %s", body[:200])
            self._dead_letter_raw(method, body, headers, "invalid json")
            return

        try:
            cid = message.pop("correlation_id", properties.correlation_id or "-")
            correlation_id_var.set(cid)
            event_type = (
                message.get("event")
                or headers.get("x-routing-key")
                or method.routing_key
            )
            message["event"] = event_type
            attempt = int(headers.get("x-attempt", 0))
            logger.info(
                "Received event: %s for user: %s cid=%s attempt=%d",
                event_type,
                message.get("user_id"),
                cid,
                attempt,
            )

            # Determine channels: use message override or event mapping
            channels = message.get(
                "channels", NOTIFICATION_EVENTS.get(event_type, ["inapp"])
            )
            channels_to_process = [c for c in channels if c in self.allowed_channels]
            if not channels_to_process:
                logger.debug(
                    "Skipping event %s (no channels match %s)",
                    event_type,
                    self.allowed_channels,
                )
                self._channel.basic_ack(delivery_tag=method.delivery_tag)
                return

            failed = self._deliver(message, channels_to_process)
            if failed:
                self._handle_failures(message, failed, attempt, cid)
            self._channel.basic_ack(delivery_tag=method.delivery_tag)
        except pika.exceptions.AMQPError:
            raise  # connection trouble: the message stays unacked and comes back
        except Exception as e:
            logger.exception("Error processing message: %s", e)
            self._dead_letter_raw(method, body, headers, type(e).__name__)

    def _handle_failures(
        self,
        message: dict[str, Any],
        failed: dict[str, DeliveryError],
        attempt: int,
        cid: str,
    ) -> None:
        """Retry only the channels that failed (the others were delivered)."""
        temporary = [c for c, e in failed.items() if not e.permanent]
        permanent = [c for c, e in failed.items() if e.permanent]
        retries = self._retry_queues()
        base = {**message, "correlation_id": cid}
        if temporary and attempt < len(retries):
            queue, delay = retries[attempt]
            self._republish(
                queue, {**base, "channels": temporary}, {"x-attempt": attempt + 1}
            )
            logger.warning(
                "Retrying %s for event %s in %ds",
                temporary,
                message.get("event"),
                delay,
            )
        elif temporary:
            permanent += temporary
        if permanent:
            self._republish(
                self.dead_queue,
                {**base, "channels": permanent},
                {
                    "x-attempt": attempt,
                    "x-reason": "; ".join(f"{c}: {failed[c]}" for c in permanent),
                },
            )
            logger.error(
                "Dead-lettered %s for event %s", permanent, message.get("event")
            )

    def _dead_letter_raw(
        self, method: Basic.Deliver, body: bytes, headers: dict[str, Any], reason: str
    ) -> None:
        """Keep a message that cannot be processed, instead of dropping it."""
        try:
            self._channel.basic_publish(
                exchange="",
                routing_key=self.dead_queue,
                body=body,
                properties=BasicProperties(
                    delivery_mode=2,
                    headers={
                        **headers,
                        "x-reason": reason,
                        "x-routing-key": method.routing_key,
                    },
                ),
            )
            self._channel.basic_ack(delivery_tag=method.delivery_tag)
        except Exception:
            logger.exception("Could not dead-letter a message; leaving it on the queue")
            self._channel.basic_nack(delivery_tag=method.delivery_tag, requeue=True)

    # ── health ──────────────────────────────────────────────────────────

    def _beat(self) -> None:
        """Write the time to the heartbeat file while connected to RabbitMQ; the
        container healthcheck (healthcheck.py) reads it."""
        try:
            pathlib.Path(settings.HEARTBEAT_FILE).write_text(str(time.time()))
        except OSError as e:
            logger.warning("Could not write the heartbeat file: %s", e)
        if self._connection and self._connection.is_open and not self._stopping:
            self._connection.call_later(settings.HEARTBEAT_SECONDS, self._beat)

    def start(self) -> None:
        """Consume messages; reconnect with backoff when RabbitMQ is down or the connection drops."""
        delay = 5
        while not self._stopping:
            try:
                self._connect()
                self._channel.basic_consume(
                    queue=self.queue_name,
                    on_message_callback=self._on_message,
                    auto_ack=False,
                )
                logger.info(
                    "Waiting for messages on queue: %s (channels: %s)",
                    self.queue_name,
                    self.allowed_channels,
                )
                delay = 5
                self._beat()
                self._channel.start_consuming()
                if self._stopping:
                    break
            except pika.exceptions.AMQPError as e:
                if self._stopping:
                    break
                logger.warning(
                    "RabbitMQ connection lost (%s). Reconnecting in %ds...",
                    type(e).__name__,
                    delay,
                )
                self._wake.wait(delay)
                delay = min(delay * 2, 60)

    def stop(self) -> None:
        """Stop consuming and close connection."""
        logger.info("Stopping notification consumer...")
        self._stopping = True
        self._wake.set()

        try:
            if self._channel and self._channel.is_open:
                self._channel.stop_consuming()
            if self._connection and self._connection.is_open:
                self._connection.close()
        except Exception as e:
            logger.error("Error during consumer shutdown: %s", e)

        logger.info("Notification consumer stopped.")
