"""Alembic environment of worker.notify (its own database and version table)."""

from alembic import context
from sqlalchemy import create_engine

from config import settings
from models.notification import Base

# a separate version table: a development database shared with portal-api must
# not mix this history with portal-api's alembic_version
VERSION_TABLE = "notify_alembic_version"
SYNC_URL = settings.DATABASE_URL.replace("+asyncpg", "+psycopg2")


def run_migrations_online() -> None:
    engine = create_engine(SYNC_URL, pool_pre_ping=True)
    with engine.connect() as connection:
        context.configure(
            connection=connection,
            target_metadata=Base.metadata,
            version_table=VERSION_TABLE,
        )
        with context.begin_transaction():
            context.run_migrations()


run_migrations_online()
