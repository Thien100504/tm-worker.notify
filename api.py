"""
Notification Service HTTP API.

Exposes notification queries as REST endpoints, called by portal-api.
This makes worker.notify the single owner of notification data: they live in
its own database (DATABASE_URL), whose schema it migrates itself (Alembic).

Endpoints:
  DELETE /internal/notifications?user_id=|project_id=  cleanup after a deletion
  GET  /internal/email/status                       is SMTP configured?
  POST /internal/send-email                         send one email portal-api wrote
  GET  /notifications?user_id=...&limit=20[&cursor=...][&unread_only=true][&entity_type=task]
  GET  /notifications/unread-count?user_id=...
  PATCH /notifications/{id}/read?user_id=...
  PATCH /notifications/read-all?user_id=...
"""

import base64
import logging
import secrets
import uuid
from datetime import datetime
from typing import List, Optional

from fastapi import FastAPI, Depends, Header, HTTPException, Query
from starlette.concurrency import run_in_threadpool
from pydantic import BaseModel, ConfigDict, Field, model_validator
from sqlalchemy import delete, select, func, tuple_, update as sa_update
from sqlalchemy.ext.asyncio import AsyncSession

from config import settings
from database import get_db
from models.notification import Notification
from senders.email_sender import EmailSender

logger = logging.getLogger(__name__)


def require_internal_token(
    x_internal_token: Optional[str] = Header(default=None),
) -> None:
    """Only portal-api may call this API: it sends the shared INTERNAL_API_TOKEN."""
    expected = settings.INTERNAL_API_TOKEN
    if not expected:
        return  # not configured (local development): the API is bound to 127.0.0.1
    if not x_internal_token or not secrets.compare_digest(x_internal_token, expected):
        raise HTTPException(status_code=401, detail="notification.unauthorized")


if not settings.INTERNAL_API_TOKEN:
    logger.warning(
        "INTERNAL_API_TOKEN is not set: the notification API accepts any caller."
    )

app = FastAPI(title="Notification Service API", version="1.0.0")
INTERNAL = [Depends(require_internal_token)]

# This service owns the SMTP settings; portal-api asks it to send emails
_email = EmailSender()


class EmailIn(BaseModel):
    to: str = Field(..., min_length=3, max_length=254, pattern=r"^[^@\s]+@[^@\s]+$")
    subject: str = Field(..., min_length=1, max_length=200)
    html: str = Field(..., min_length=1, max_length=50_000)
    text: str = Field(..., min_length=1, max_length=20_000)


@app.delete("/internal/notifications", dependencies=INTERNAL)
async def delete_notifications(
    user_id: Optional[uuid.UUID] = Query(default=None),
    project_id: Optional[uuid.UUID] = Query(default=None),
    db: AsyncSession = Depends(get_db, scope="function"),
):
    """Delete the notifications of a deleted user or project. This replaces the
    foreign keys that cascaded when the table lived in portal-api's database."""
    if user_id is None and project_id is None:
        raise HTTPException(status_code=422, detail="notification.filter_required")
    query = delete(Notification)
    if user_id is not None:
        query = query.where(Notification.user_id == user_id)
    if project_id is not None:
        query = query.where(Notification.project_id == project_id)
    result = await db.execute(query)
    return {"deleted": result.rowcount or 0}


@app.get("/internal/email/status", dependencies=INTERNAL)
async def email_status():
    """Whether emails can be sent (SMTP configured), so the web page can offer
    features that need it, such as resetting a forgotten password."""
    return {"configured": _email.configured}


@app.post("/internal/send-email", dependencies=INTERNAL)
async def send_email(body: EmailIn):
    """Send one email written by portal-api. 503 without SMTP, 502 when it fails."""
    if not _email.configured:
        raise HTTPException(status_code=503, detail="email.not_configured")
    # smtplib blocks (and retries with sleeps): keep it off the event loop
    sent = await run_in_threadpool(
        _email.send_direct, body.to, body.subject, body.html, body.text
    )
    if not sent:
        raise HTTPException(status_code=502, detail="email.send_failed")
    return {"sent": True}


class NotificationResponse(BaseModel):
    id: uuid.UUID
    event_type: Optional[str] = None
    title: str
    title_key: Optional[str] = None
    title_params: Optional[dict] = None
    message: Optional[str] = None
    message_key: Optional[str] = None
    message_params: Optional[dict] = None
    event_data: Optional[dict] = None
    type: str
    entity_type: Optional[str] = None
    entity_id: Optional[uuid.UUID] = None
    project_id: Optional[uuid.UUID] = None
    is_read: bool
    created_at: datetime
    model_config = ConfigDict(from_attributes=True)

    @model_validator(mode="after")
    def extract_i18n_from_event_data(self):
        """Pull title_key/message_key from event_data JSON for older records."""
        if self.event_data:
            if not self.title_key:
                self.title_key = self.event_data.get("title_key")
            if not self.title_params:
                self.title_params = self.event_data.get("title_params")
            if not self.message_key:
                self.message_key = self.event_data.get("message_key")
            if not self.message_params:
                self.message_params = self.event_data.get("message_params")
        return self


class UnreadCountResponse(BaseModel):
    count: int


class NotificationPage(BaseModel):
    """One page of a user's notifications, newest first.

    `next_cursor` fetches the page after this one (None on the last page).
    `total` counts every notification under the filter; `counts` counts all of
    the user's notifications per entity_type, for the filter chips."""

    items: List[NotificationResponse]
    next_cursor: Optional[str] = None
    total: int
    counts: dict[str, int]


@app.get("/health")
async def health():
    return {"status": "ok", "service": "notification"}


def _encode_cursor(n: Notification) -> str:
    raw = f"{n.created_at.isoformat()}|{n.id}"
    return base64.urlsafe_b64encode(raw.encode()).decode().rstrip("=")


def _decode_cursor(cursor: str) -> tuple[datetime, uuid.UUID]:
    try:
        raw = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)).decode()
        at, nid = raw.split("|", 1)
        return datetime.fromisoformat(at), uuid.UUID(nid)
    except Exception:
        raise HTTPException(status_code=422, detail="invalid cursor")


@app.get("/notifications", response_model=NotificationPage, dependencies=INTERNAL)
async def list_notifications(
    user_id: uuid.UUID = Query(...),
    limit: int = Query(default=20, ge=1, le=100),
    cursor: Optional[str] = Query(default=None, max_length=200),
    unread_only: bool = Query(default=False),
    entity_type: Optional[str] = Query(default=None, max_length=50),
    db: AsyncSession = Depends(get_db, scope="function"),
):
    """Keyset paging (newest first, ties by id): a notification arriving
    between two requests does not shift the next page, as an offset would."""
    mine = Notification.user_id == str(user_id)
    conds = [mine]
    if unread_only:
        conds.append(Notification.is_read.is_(False))
    if entity_type:
        conds.append(Notification.entity_type == entity_type)
    total = await db.scalar(select(func.count(Notification.id)).where(*conds)) or 0
    page_conds = list(conds)
    if cursor:
        at, nid = _decode_cursor(cursor)
        page_conds.append(
            tuple_(Notification.created_at, Notification.id) < tuple_(at, nid)
        )
    result = await db.execute(
        select(Notification)
        .where(*page_conds)
        .order_by(Notification.created_at.desc(), Notification.id.desc())
        .limit(limit + 1)
    )
    rows = list(result.scalars().all())
    more = len(rows) > limit
    rows = rows[:limit]
    per_type = await db.execute(
        select(Notification.entity_type, func.count(Notification.id))
        .where(mine)
        .group_by(Notification.entity_type)
    )
    counts = {(t or "other"): n for t, n in per_type.all()}
    return NotificationPage(
        items=rows,
        next_cursor=_encode_cursor(rows[-1]) if more and rows else None,
        total=total,
        counts=counts,
    )


@app.get(
    "/notifications/unread-count",
    response_model=UnreadCountResponse,
    dependencies=INTERNAL,
)
async def unread_count(
    user_id: uuid.UUID = Query(...),
    db: AsyncSession = Depends(get_db, scope="function"),
):
    count = (
        await db.scalar(
            select(func.count(Notification.id)).where(
                Notification.user_id == str(user_id),
                Notification.is_read.is_(False),
            )
        )
        or 0
    )
    return UnreadCountResponse(count=count)


@app.patch(
    "/notifications/{notif_id}/read",
    response_model=NotificationResponse,
    dependencies=INTERNAL,
)
async def mark_read(
    notif_id: uuid.UUID,
    user_id: uuid.UUID = Query(...),
    db: AsyncSession = Depends(get_db, scope="function"),
):
    result = await db.execute(
        sa_update(Notification)
        .where(Notification.id == str(notif_id), Notification.user_id == str(user_id))
        .values(is_read=True)
        .returning(Notification.id)
    )
    if not result.fetchone():
        raise HTTPException(status_code=404, detail="notification.not_found")
    await db.flush()

    notif = await db.execute(
        select(Notification).where(Notification.id == str(notif_id))
    )
    return notif.scalar_one()


@app.patch("/notifications/read-all", dependencies=INTERNAL)
async def mark_all_read(
    user_id: uuid.UUID = Query(...),
    db: AsyncSession = Depends(get_db, scope="function"),
):
    result = await db.execute(
        sa_update(Notification)
        .where(Notification.user_id == str(user_id), Notification.is_read.is_(False))
        .values(is_read=True)
        .returning(Notification.id)
    )
    return {"marked_read": len(result.fetchall())}
