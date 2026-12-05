"""Internal API (token, cleanup, email), production guard, healthcheck."""

import time
from datetime import datetime, timedelta, timezone
import uuid
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

import api
import healthcheck
from config import Settings, settings

TOKEN = {"X-Internal-Token": settings.INTERNAL_API_TOKEN}
MAIL = {"to": "lan@example.com", "subject": "Hi", "html": "<p>x</p>", "text": "x"}


class FakeDB:
    def __init__(self, rowcount=3):
        self.executed = []
        self.rowcount = rowcount

    async def execute(self, stmt):
        self.executed.append(str(stmt))
        return SimpleNamespace(rowcount=self.rowcount)


@pytest.fixture
def client():
    db = FakeDB()

    async def fake_db():
        yield db

    api.app.dependency_overrides[api.get_db] = fake_db
    yield TestClient(api.app), db
    api.app.dependency_overrides.clear()


def test_internal_routes_need_the_token(client):
    c, _ = client
    assert c.get("/internal/email/status").status_code == 401
    assert (
        c.get(
            "/internal/email/status", headers={"X-Internal-Token": "wrong"}
        ).status_code
        == 401
    )


def test_delete_notifications_of_a_user_or_project(client):
    c, db = client
    uid = uuid.uuid4()
    r = c.delete(f"/internal/notifications?user_id={uid}", headers=TOKEN)
    assert r.json() == {"deleted": 3}
    assert "DELETE FROM notifications" in db.executed[0] and "user_id" in db.executed[0]
    r = c.delete(f"/internal/notifications?project_id={uuid.uuid4()}", headers=TOKEN)
    assert "project_id" in db.executed[1]


def test_delete_without_a_filter_is_refused(client):
    c, db = client
    r = c.delete("/internal/notifications", headers=TOKEN)
    assert r.status_code == 422 and db.executed == []


def test_send_email(client):
    c, _ = client
    assert c.get("/internal/email/status", headers=TOKEN).json() == {
        "configured": False
    }
    assert c.post("/internal/send-email", json=MAIL, headers=TOKEN).status_code == 503
    assert (
        c.post(
            "/internal/send-email", json={**MAIL, "to": "nope"}, headers=TOKEN
        ).status_code
        == 422
    )
    with (
        patch.object(api._email, "_host", "smtp.example.com"),
        patch.object(api._email, "_send_with_retry", return_value=True),
    ):
        assert c.post("/internal/send-email", json=MAIL, headers=TOKEN).json() == {
            "sent": True
        }
    with (
        patch.object(api._email, "_host", "smtp.example.com"),
        patch.object(api._email, "_send_with_retry", return_value=False),
    ):
        assert (
            c.post("/internal/send-email", json=MAIL, headers=TOKEN).status_code == 502
        )


# ── production guard ──────────────────────────────────────────────────


@pytest.mark.parametrize("token", ["", "short"])
def test_production_refuses_a_missing_or_short_token(token):
    with pytest.raises(ValidationError):
        Settings(ENVIRONMENT="production", INTERNAL_API_TOKEN=token)


def test_production_accepts_a_real_token_and_development_anything():
    Settings(ENVIRONMENT="production", INTERNAL_API_TOKEN="x" * 32)
    Settings(ENVIRONMENT="development", INTERNAL_API_TOKEN="")


# ── healthcheck ───────────────────────────────────────────────────────


@pytest.fixture
def beat(tmp_path):
    path = tmp_path / "beat"
    with patch.object(settings, "HEARTBEAT_FILE", str(path)):
        yield path


def test_healthy_when_consumer_beats_and_api_answers(beat, monkeypatch):
    beat.write_text(str(time.time()))
    monkeypatch.setenv("NOTIFY_MODE", "all")
    with patch.object(healthcheck, "api_ok", return_value=True):
        assert healthcheck.main() == 0


@pytest.mark.parametrize("content", [None, "0", "garbage"])
def test_unhealthy_without_a_recent_heartbeat(beat, monkeypatch, content):
    if content is not None:
        beat.write_text(content)
    monkeypatch.setenv("NOTIFY_MODE", "consumer")
    assert healthcheck.main() == 1


def test_unhealthy_when_the_api_does_not_answer(beat, monkeypatch):
    beat.write_text(str(time.time()))
    monkeypatch.setenv("NOTIFY_MODE", "all")
    with patch.object(healthcheck, "api_ok", return_value=False):
        assert healthcheck.main() == 1


def test_api_only_mode_ignores_the_heartbeat(beat, monkeypatch):
    monkeypatch.setenv("NOTIFY_MODE", "api")
    with patch.object(healthcheck, "api_ok", return_value=True):
        assert healthcheck.main() == 0


def test_every_route_commits_before_responding():
    """get_db commits in its exit code; with the default (request) scope
    FastAPI runs that after the response, and a read right after a write
    (a notification marked read, then the list) could see the old rows."""
    from fastapi.routing import APIRoute

    def db_scopes(dependant):
        for sub in dependant.dependencies:
            if sub.call is api.get_db:
                yield sub.scope
            yield from db_scopes(sub)

    scopes = [
        (route.path, scope)
        for route in api.app.routes
        if isinstance(route, APIRoute)
        for scope in db_scopes(route.dependant)
    ]
    assert len(scopes) >= 5
    assert [s for s in scopes if s[1] != "function"] == []


class PageDB:
    """Answers the three queries of GET /notifications in order."""

    def __init__(self, rows, total, per_type):
        self.rows, self.total, self.per_type = rows, total, per_type
        self.sql = []

    async def scalar(self, stmt):
        self.sql.append(str(stmt))
        return self.total

    async def execute(self, stmt):
        self.sql.append(str(stmt))
        if "GROUP BY" in str(stmt):
            return SimpleNamespace(all=lambda: self.per_type)
        return SimpleNamespace(scalars=lambda: SimpleNamespace(all=lambda: self.rows))


def _row(minutes_ago):
    return SimpleNamespace(
        id=uuid.uuid4(),
        title="T",
        type="info",
        entity_type="task",
        is_read=False,
        created_at=datetime.now(timezone.utc) - timedelta(minutes=minutes_ago),
    )


@pytest.fixture
def paged():
    def make(rows, total=41, per_type=(("task", 30), ("sprint", 11), (None, 2))):
        db = PageDB(rows, total, list(per_type))

        async def fake_db():
            yield db

        api.app.dependency_overrides[api.get_db] = fake_db
        return TestClient(api.app), db

    yield make
    api.app.dependency_overrides.clear()


def test_notifications_are_paged_by_cursor_with_filters_and_counts(paged):
    rows = [_row(1), _row(2), _row(3)]  # limit + 1 rows: there is a next page
    c, db = paged(rows)
    uid = uuid.uuid4()
    r = c.get(
        f"/notifications?user_id={uid}&limit=2&unread_only=true&entity_type=task",
        headers=TOKEN,
    )
    assert r.status_code == 200, r.text
    body = r.json()
    assert len(body["items"]) == 2 and body["total"] == 41
    assert body["counts"] == {"task": 30, "sprint": 11, "other": 2}
    for sql in db.sql[:2]:  # the count and the page
        assert "is_read" in sql and "entity_type" in sql
    assert "LIMIT" in db.sql[1] and "OFFSET" not in db.sql[1]
    # the cursor is the last row shown: the next request starts after it
    at, nid = api._decode_cursor(body["next_cursor"])
    assert nid == rows[1].id and at == rows[1].created_at
    c.get(
        f"/notifications?user_id={uid}&limit=2&cursor={body['next_cursor']}",
        headers=TOKEN,
    )
    assert "(notifications.created_at, notifications.id) <" in db.sql[4]


def test_the_last_page_has_no_cursor_and_bad_input_is_refused(paged):
    c, _ = paged([_row(1)])
    uid = uuid.uuid4()
    r = c.get(f"/notifications?user_id={uid}&limit=2", headers=TOKEN)
    assert r.json()["next_cursor"] is None
    assert c.get(f"/notifications?user_id={uid}").status_code == 401
    assert (
        c.get(f"/notifications?user_id={uid}&limit=500", headers=TOKEN).status_code
        == 422
    )
    assert (
        c.get(f"/notifications?user_id={uid}&cursor=nope", headers=TOKEN).status_code
        == 422
    )
