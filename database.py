"""
Notification Service Database — owns its own PostgreSQL database.

Provides both sync engine (for RabbitMQ consumer) and async engine (for HTTP API).
"""

import logging
import pathlib

from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.orm import sessionmaker, Session

from config import settings

logger = logging.getLogger(__name__)

_sync_url = settings.DATABASE_URL.replace("+asyncpg", "+psycopg2")

sync_engine = create_engine(_sync_url, pool_pre_ping=True)
async_engine = create_async_engine(settings.DATABASE_URL, pool_pre_ping=True)

SyncSessionLocal = sessionmaker(bind=sync_engine, class_=Session)
AsyncSessionLocal = sessionmaker(
    bind=async_engine, class_=AsyncSession, expire_on_commit=False
)


def ensure_database() -> None:
    """Create this service's database when it does not exist yet (first start on
    a server). Needs the CREATEDB right; without it the database must be made by hand."""
    url = make_url(_sync_url)
    name = url.database
    admin = create_engine(url.set(database="postgres"), isolation_level="AUTOCOMMIT")
    try:
        with admin.connect() as conn:
            exists = conn.execute(
                text("SELECT 1 FROM pg_database WHERE datname = :n"), {"n": name}
            ).scalar()
            if not exists:
                # identifiers cannot be bound parameters: quote it
                conn.execute(text(f'CREATE DATABASE "{name.replace(chr(34), "")}"'))
                logger.info("Created database %s", name)
    finally:
        admin.dispose()


def init_db():
    """Startup: make sure the database exists and its schema is up to date
    (Alembic, version table notify_alembic_version). Replaces create_all, which
    never changed an existing table."""
    from alembic import command
    from alembic.config import Config

    try:
        ensure_database()
    except Exception as e:  # e.g. no CREATEDB right: the migration says what is wrong
        logger.warning("Could not check/create the database: %s", type(e).__name__)
    cfg = Config(str(pathlib.Path(__file__).with_name("alembic.ini")))
    cfg.set_main_option(
        "script_location", str(pathlib.Path(__file__).with_name("migrations"))
    )
    command.upgrade(cfg, "head")


async def get_db():
    """FastAPI dependency for async sessions.

    Use it as ``Depends(get_db, scope="function")``: with the default
    (request) scope FastAPI sends the response before this commit runs, so a
    notification marked read could still be read back unread by the request
    right after, and a failed commit was never reported.
    tests/test_api_and_health.py checks every route.
    """
    async with AsyncSessionLocal() as session:
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise
