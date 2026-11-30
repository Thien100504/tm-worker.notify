"""Copy the notifications from portal-api's database into this service's own one.

One-off, when moving to a separate database. Safe to run again: rows that are
already there (same id) are skipped. The source table is only read.

usage: python -m scripts.copy_legacy_notifications <source database URL>
  (the target is DATABASE_URL; run init_db / main.py once first so the table exists)
"""

import sys

from sqlalchemy import MetaData, Table, create_engine, func, select
from sqlalchemy.dialects.postgresql import insert

from config import settings

BATCH = 500


def _sync(url: str) -> str:
    return url.replace("+asyncpg", "+psycopg2")


def copy(source_url: str) -> tuple[int, int]:
    """(rows in the source, rows inserted)."""
    src = create_engine(_sync(source_url))
    dst = create_engine(_sync(settings.DATABASE_URL))
    if src.url.render_as_string() == dst.url.render_as_string():
        raise SystemExit("source and target are the same database")
    source = Table("notifications", MetaData(), autoload_with=src)
    target = Table("notifications", MetaData(), autoload_with=dst)
    columns = [c.name for c in target.columns if c.name in source.columns]
    total = inserted = 0
    with src.connect() as s, dst.begin() as d:
        total = s.execute(select(func.count()).select_from(source)).scalar()
        rows = s.execute(
            select(*[source.c[c] for c in columns]).order_by(source.c.created_at)
        )
        while batch := rows.fetchmany(BATCH):
            stmt = insert(target).values([dict(r._mapping) for r in batch])
            result = d.execute(stmt.on_conflict_do_nothing(index_elements=["id"]))
            inserted += result.rowcount or 0
    return total, inserted


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit(__doc__)
    total, inserted = copy(sys.argv[1])
    print(
        f"source rows: {total}, inserted: {inserted}, already there: {total - inserted}"
    )
