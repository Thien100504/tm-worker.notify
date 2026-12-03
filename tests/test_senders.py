"""Senders report a failed delivery (temporary or permanent) instead of only logging it."""

import smtplib
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from senders.email_sender import EmailSender
from senders.errors import DeliveryError
from senders.inapp_sender import InAppSender
from senders.telegram_sender import TelegramSender

# ── email ─────────────────────────────────────────────────────────────


def _email():
    s = EmailSender()
    s._host, s._max_retries = "smtp.example.com", 0
    return s


MAIL = {"event": "task.assigned", "email": "lan@example.com", "title": "Hi"}


def test_email_sent():
    s = _email()
    with patch("senders.email_sender.smtplib.SMTP"):
        s.send(MAIL)


def test_email_network_error_is_temporary():
    s = _email()
    with patch("senders.email_sender.smtplib.SMTP", side_effect=OSError("timeout")):
        with pytest.raises(DeliveryError) as exc:
            s.send(MAIL)
    assert exc.value.permanent is False


def test_email_bad_credentials_are_permanent():
    s = _email()
    err = smtplib.SMTPAuthenticationError(535, b"bad")
    with patch("senders.email_sender.smtplib.SMTP", side_effect=err):
        with pytest.raises(DeliveryError) as exc:
            s.send(MAIL)
    assert exc.value.permanent is True


def test_email_without_smtp_or_address_is_skipped_quietly():
    s = EmailSender()
    s._host = ""
    s.send(MAIL)  # not configured: nothing to retry
    s._host = "smtp.example.com"
    s.send({"event": "task.assigned"})  # no address


# ── telegram ──────────────────────────────────────────────────────────


def _telegram():
    s = TelegramSender()
    s._bot_token, s._max_retries = "123:abc", 0
    s._api_base = "https://api.telegram.org/bot123:abc"
    return s


TG = {"event": "task.assigned", "telegram_chat_id": "42", "title": "Hi"}


@pytest.mark.parametrize("status, permanent", [(500, False), (400, True), (403, True)])
def test_telegram_failures(status, permanent):
    s = _telegram()
    response = SimpleNamespace(status_code=status, text="err", json=lambda: {})
    with patch("senders.telegram_sender.requests.post", return_value=response):
        with pytest.raises(DeliveryError) as exc:
            s.send(TG)
    assert exc.value.permanent is permanent


def test_telegram_sent():
    s = _telegram()
    ok = SimpleNamespace(status_code=200, text="ok", json=lambda: {})
    with patch("senders.telegram_sender.requests.post", return_value=ok):
        s.send(TG)


# ── in-app ────────────────────────────────────────────────────────────


class FakeRedis:
    def __init__(self):
        self.keys = {}
        self.published = []

    def set(self, key, value, ex=None, nx=False):
        if nx and key in self.keys:
            return None
        self.keys[key] = value
        return True

    def delete(self, key):
        self.keys.pop(key, None)

    def publish(self, channel, payload):
        self.published.append(channel)


def _inapp():
    with patch("senders.inapp_sender.redis.from_url", return_value=FakeRedis()):
        return InAppSender()


def _session(fail=False):
    session = MagicMock()
    session.__enter__.return_value = session
    if fail:
        session.commit.side_effect = RuntimeError("db down")
    return session


NOTE = {
    "event": "task.updated",
    "user_id": "11111111-1111-1111-1111-111111111111",
    "task_id": "t-1",
    "title_key": "notif.task_updated",
    "title_params": {"field": "status"},
}


def test_inapp_saved_and_pushed():
    s = _inapp()
    with patch("senders.inapp_sender.SyncSessionLocal", return_value=_session()):
        s.send(NOTE)
    assert s._redis.published == [f"notifications:{NOTE['user_id']}"]


def test_same_notification_twice_is_saved_once():
    s = _inapp()
    session = _session()
    with patch("senders.inapp_sender.SyncSessionLocal", return_value=session):
        s.send(NOTE)
        s.send(NOTE)
    assert session.add.call_count == 1


def test_a_different_update_of_the_same_task_is_not_a_duplicate():
    s = _inapp()
    session = _session()
    with patch("senders.inapp_sender.SyncSessionLocal", return_value=session):
        s.send(NOTE)
        s.send({**NOTE, "title_params": {"field": "priority"}})
    assert session.add.call_count == 2


def test_not_saved_means_not_marked_as_sent():
    s = _inapp()
    with patch(
        "senders.inapp_sender.SyncSessionLocal", return_value=_session(fail=True)
    ):
        with pytest.raises(DeliveryError) as exc:
            s.send(NOTE)
    assert exc.value.permanent is False
    assert s._redis.keys == {}  # the retry will not be taken for a duplicate
    with patch("senders.inapp_sender.SyncSessionLocal", return_value=_session()):
        s.send(NOTE)
    assert len(s._redis.keys) == 1


# ── what a skip and the logs say ──────────────────────────────────────


def test_unconfigured_senders_say_they_skipped():
    tg = TelegramSender()
    tg._bot_token = ""
    assert tg.send({"event": "task.assigned", "telegram_chat_id": "-1"}) is False
    mail = EmailSender()
    mail._host = ""
    assert mail.send(MAIL) is False
    assert _email().send({"event": "task.assigned"}) is False  # no address


def test_email_logs_mask_the_address(caplog):
    from senders.email_sender import mask_email

    assert mask_email("lan@example.com") == "la***@example.com"
    assert mask_email("not-an-address") == "***"
    with (
        caplog.at_level("INFO", logger="senders.email_sender"),
        patch("senders.email_sender.smtplib.SMTP"),
    ):
        _email().send(MAIL)
    text = " ".join(r.getMessage() for r in caplog.records)
    assert "la***@example.com" in text and "lan@example.com" not in text
