"""Consumer: a message is acknowledged only once delivered, retried or dead-lettered."""

import json
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from config import settings
from consumers.notification_consumer import NotificationConsumer
from senders.errors import DeliveryError


class FakeSender:
    def __init__(self, error=None):
        self.error = error
        self.sent = []

    def send(self, message):
        self.sent.append(message)
        if self.error:
            raise self.error


def _consumer(**senders):
    with (
        patch("consumers.notification_consumer.InAppSender"),
        patch("consumers.notification_consumer.EmailSender"),
        patch("consumers.notification_consumer.TelegramSender"),
    ):
        c = NotificationConsumer("notification_queue", ["inapp", "email", "telegram"])
    c._sender_map = senders
    c._channel = MagicMock()
    return c


def _deliver(c, body, headers=None, routing_key="task.assigned"):
    method = SimpleNamespace(delivery_tag=7, routing_key=routing_key)
    props = SimpleNamespace(headers=headers, correlation_id="cid-1")
    raw = body if isinstance(body, bytes) else json.dumps(body).encode()
    c._on_message(c._channel, method, props, raw)


def _published(c):
    """(queue, body, headers) of every basic_publish call."""
    out = []
    for call in c._channel.basic_publish.call_args_list:
        kw = call.kwargs
        body = kw["body"]
        try:
            body = json.loads(body)
        except ValueError:
            pass
        out.append((kw["routing_key"], body, kw["properties"].headers))
    return out


MSG = {"event": "task.assigned", "user_id": "u-1", "channels": ["inapp", "telegram"]}


def test_all_sent_is_acknowledged_and_nothing_republished():
    inapp, tg = FakeSender(), FakeSender()
    c = _consumer(inapp=inapp, telegram=tg)
    _deliver(c, MSG)
    c._channel.basic_ack.assert_called_once_with(delivery_tag=7)
    c._channel.basic_publish.assert_not_called()
    assert len(inapp.sent) == len(tg.sent) == 1


def test_only_the_failed_channel_is_retried_later():
    inapp, tg = FakeSender(), FakeSender(DeliveryError("timeout"))
    c = _consumer(inapp=inapp, telegram=tg)
    _deliver(c, MSG)
    [(queue, body, headers)] = _published(c)
    assert queue == "notification_queue.retry.1"
    assert body["channels"] == ["telegram"]  # in-app was delivered
    assert body["correlation_id"] == "cid-1"
    assert headers == {"x-attempt": 1}
    c._channel.basic_ack.assert_called_once()


@pytest.mark.parametrize("attempt", [1, 2])
def test_each_retry_waits_longer(attempt):
    c = _consumer(inapp=FakeSender(DeliveryError("db down")))
    _deliver(c, {**MSG, "channels": ["inapp"]}, headers={"x-attempt": attempt})
    [(queue, _, headers)] = _published(c)
    assert queue == f"notification_queue.retry.{attempt + 1}"
    assert headers["x-attempt"] == attempt + 1


def test_after_the_last_retry_it_is_dead_lettered_not_lost():
    c = _consumer(inapp=FakeSender(DeliveryError("db down")))
    last = len(settings.RETRY_DELAYS)
    _deliver(c, {**MSG, "channels": ["inapp"]}, headers={"x-attempt": last})
    [(queue, body, headers)] = _published(c)
    assert queue == "notification_queue.dead"
    assert body["channels"] == ["inapp"]
    assert "inapp: db down" in headers["x-reason"]
    c._channel.basic_ack.assert_called_once()


def test_a_permanent_failure_goes_straight_to_the_dead_letter_queue():
    tg = FakeSender(DeliveryError("chat not found", permanent=True))
    c = _consumer(inapp=FakeSender(), telegram=tg)
    _deliver(c, MSG)
    [(queue, body, _)] = _published(c)
    assert queue == "notification_queue.dead"
    assert body["channels"] == ["telegram"]


def test_an_unexpected_sender_error_is_retried():
    c = _consumer(inapp=FakeSender(RuntimeError("boom")))
    _deliver(c, {**MSG, "channels": ["inapp"]})
    assert _published(c)[0][0] == "notification_queue.retry.1"


def test_invalid_json_is_kept_in_the_dead_letter_queue():
    c = _consumer(inapp=FakeSender())
    _deliver(c, b"{not json")
    [(queue, body, headers)] = _published(c)
    assert queue == "notification_queue.dead" and body == b"{not json"
    assert headers["x-reason"] == "invalid json"
    c._channel.basic_ack.assert_called_once()


def test_if_even_dead_lettering_fails_the_message_stays_on_the_queue():
    c = _consumer(inapp=FakeSender())
    c._channel.basic_publish.side_effect = RuntimeError("channel closed")
    _deliver(c, b"{not json")
    c._channel.basic_nack.assert_called_once_with(delivery_tag=7, requeue=True)
    c._channel.basic_ack.assert_not_called()


def test_channels_this_consumer_does_not_handle_are_acknowledged():
    c = _consumer(inapp=FakeSender())
    c.allowed_channels = ["inapp"]
    _deliver(c, {**MSG, "channels": ["telegram"]})
    c._channel.basic_ack.assert_called_once()
    c._channel.basic_publish.assert_not_called()


def test_connect_declares_retry_and_dead_letter_queues():
    c = _consumer()
    conn = MagicMock()
    with patch(
        "consumers.notification_consumer.pika.BlockingConnection", return_value=conn
    ):
        c._connect()
    channel = conn.channel.return_value
    declared = {
        call.kwargs["queue"]: call.kwargs.get("arguments")
        for call in channel.queue_declare.call_args_list
    }
    # the main queue is declared exactly as before (no new arguments)
    assert declared["notification_queue"] is None
    assert declared["notification_queue.retry.1"] == {
        "x-message-ttl": settings.RETRY_DELAYS[0] * 1000,
        "x-dead-letter-exchange": "",
        "x-dead-letter-routing-key": "notification_queue",
    }
    assert "notification_queue.dead" in declared


def test_heartbeat_is_written_and_rescheduled(tmp_path):
    c = _consumer()
    c._connection = MagicMock(is_open=True)
    beat = tmp_path / "beat"
    with patch.object(settings, "HEARTBEAT_FILE", str(beat)):
        c._beat()
    assert float(beat.read_text()) > 0
    c._connection.call_later.assert_called_once_with(
        settings.HEARTBEAT_SECONDS, c._beat
    )


class SkippingSender(FakeSender):
    def send(self, message):
        super().send(message)
        return False  # e.g. no bot token: nothing was sent


def test_a_skipped_channel_is_logged_as_skipped_not_sent(caplog):
    inapp, tg = FakeSender(), SkippingSender()
    c = _consumer(inapp=inapp, telegram=tg)
    with caplog.at_level("INFO", logger="consumers.notification_consumer"):
        _deliver(c, MSG)
    lines = [r.getMessage() for r in caplog.records]
    assert "Sent inapp notification for event: task.assigned" in lines
    assert "Skipped telegram notification for event: task.assigned" in lines
    assert not any(line.startswith("Sent telegram") for line in lines)
    c._channel.basic_ack.assert_called_once_with(delivery_tag=7)
