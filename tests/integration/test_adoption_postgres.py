"""Taking over an existing PostgreSQL database: adopt, bootstrap with the
section-list schema, ensure_database, separate() and per-transaction timeouts."""

from __future__ import annotations

import uuid
from pathlib import Path

import pytest
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine

from krossdb import ConnectionConfig, DatabaseFactory, DatabaseKind, NodeConfig
from krossdb.core.exceptions import QueryTimeoutError
from krossdb.migrations import MigrationRunner, bootstrap, ensure_database, load_sql_directory
from krossdb.uow.sqlalchemy_uow import SQLAlchemyUnitOfWork

pytestmark = pytest.mark.integration

_SECTION_LIST = Path(__file__).resolve().parents[2] / "examples" / "section-list-schema.json"


def _folder(tmp_path: Path) -> Path:
    folder = tmp_path / "migrations"
    folder.mkdir()
    (folder / "0001_baseline.sql").write_text("SELECT 1;", encoding="utf-8")
    (folder / "0002_order_note.sql").write_text(
        "ALTER TABLE orders ADD COLUMN IF NOT EXISTS note TEXT;", encoding="utf-8"
    )
    (folder / "0003_order_ref.sql").write_text(
        "ALTER TABLE orders ADD COLUMN IF NOT EXISTS ref VARCHAR(20);", encoding="utf-8"
    )
    return folder


async def test_new_database_bootstrap_then_adopt_an_existing_one(postgres_dsn, tmp_path):
    folder = _folder(tmp_path)
    name = f"kdb_{uuid.uuid4().hex[:12]}"
    dsn = make_url(postgres_dsn).set(database=name).render_as_string(hide_password=False)

    first = await bootstrap(dsn, schema=_SECTION_LIST, migrations=folder, create_database=True)
    assert first.database_created
    assert {c.table for c in first.schema_changes} >= {"suppliers", "orders"}
    assert first.routines == 3  # one function, DROP + CREATE for one trigger
    assert first.applied_versions == (1, 2, 3)

    again = await bootstrap(dsn, schema=_SECTION_LIST, migrations=folder, create_database=True)
    assert not again.database_created
    assert again.schema_changes == ()
    assert again.applied_versions == ()
    # Columns added by SQL files but absent from the schema are reported, never dropped.
    assert {(c.table, c.name) for c in again.skipped_changes} == {("orders", "note"), ("orders", "ref")}

    # The same database as if a hand-written runner had applied 0001-0002.
    engine = create_async_engine(dsn)
    try:
        async with engine.begin() as c:
            await c.execute(text("DROP TABLE krossdb_schema_migrations"))
            await c.execute(text("ALTER TABLE orders DROP COLUMN ref"))
            await c.execute(text(
                "CREATE TABLE schema_migrations (version VARCHAR(4) PRIMARY KEY, name VARCHAR(255))"
            ))
            await c.execute(text(
                "INSERT INTO schema_migrations VALUES ('0001', '0001_baseline.sql'), "
                "('0002', '0002_order_note.sql')"
            ))
        runner = MigrationRunner(load_sql_directory(folder, dialect="postgresql"))
        assert await runner.adopt_async(engine) == (1, 2)
        assert await runner.apply_async(engine) == (3,)
    finally:
        await engine.dispose()
    assert await ensure_database(dsn) is False


async def test_timeouts_apply_per_transaction_and_map_to_query_timeout(postgres_dsn):
    config = ConnectionConfig(
        name="pg", kind=DatabaseKind.POSTGRESQL, nodes=[NodeConfig(dsn=postgres_dsn)],
        statement_timeout_seconds=0.5, lock_timeout_seconds=2,
    )
    async with DatabaseFactory([config]) as factory:
        adapter = factory.get("pg")
        async with adapter.acquire() as session:
            values = (await session.execute(text(
                "SELECT current_setting('statement_timeout'), current_setting('lock_timeout')"
            ))).one()
        assert tuple(values) == ("500ms", "2s")
        with pytest.raises(QueryTimeoutError):
            async with adapter.acquire() as session:
                await session.execute(text("SELECT pg_sleep(2)"))
        async with adapter.acquire() as session:  # the breaker did not open
            assert (await session.execute(text("SELECT 1"))).scalar_one() == 1


async def test_separate_keeps_its_work_when_the_unit_of_work_rolls_back(postgres_dsn):
    table = f"sep_{uuid.uuid4().hex[:8]}"
    config = ConnectionConfig(name="pg", kind=DatabaseKind.POSTGRESQL, nodes=[NodeConfig(dsn=postgres_dsn)])
    async with DatabaseFactory([config]) as factory:
        adapter = factory.get("pg")
        async with adapter.acquire() as session:
            await session.execute(text(f"CREATE TABLE {table} (id INT PRIMARY KEY)"))
        with pytest.raises(RuntimeError):
            async with SQLAlchemyUnitOfWork(adapter):
                async with adapter.acquire() as session:
                    await session.execute(text(f"INSERT INTO {table} VALUES (1)"))
                async with adapter.separate() as session:
                    await session.execute(text(f"INSERT INTO {table} VALUES (2)"))
                raise RuntimeError("roll back the outer transaction")
        async with adapter.acquire() as session:
            ids = (await session.execute(text(f"SELECT id FROM {table}"))).scalars().all()
            await session.execute(text(f"DROP TABLE {table}"))
        assert ids == [2]
