"""Taking over an existing database: adopt, additive bootstrap, ensure_database,
separate sessions and per-transaction timeouts (SQLite and pure-unit parts)."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml
from sqlalchemy import Column, Integer, MetaData, String, Table, create_engine, inspect, text
from sqlalchemy.exc import OperationalError
from typer.testing import CliRunner

from krossdb import ConnectionConfig, DatabaseFactory, DatabaseKind, NodeConfig
from krossdb.cli.commands.schema import app
from krossdb.core.exception_mapper import translate_sync
from krossdb.core.exceptions import (
    ConfigurationError,
    KrossDBError,
    QueryTimeoutError,
    UnsupportedOperationError,
)
from krossdb.migrations import (
    MigrationRunner,
    apply_schema,
    bootstrap,
    ensure_database,
    load_sql_directory,
)
from krossdb.uow.sqlalchemy_uow import SQLAlchemyUnitOfWork

pytestmark = pytest.mark.unit


def _sql_folder(tmp_path: Path, files: dict[str, str]) -> Path:
    folder = tmp_path / "migrations"
    folder.mkdir()
    for name, body in files.items():
        (folder / name).write_text(body, encoding="utf-8")
    return folder


FILES = {
    "0001_baseline.sql": "SELECT 1;",
    "0002_widgets.sql": "CREATE TABLE widgets (id INTEGER PRIMARY KEY, name TEXT NOT NULL);",
    "0004_quantity.sql": "ALTER TABLE widgets ADD COLUMN quantity INTEGER NOT NULL DEFAULT 0;",
}


@pytest.fixture
def engines():
    created: list = []

    def make(url: str):
        engine = create_engine(url)
        created.append(engine)
        return engine

    yield make
    for engine in created:
        engine.dispose()


def _legacy_db(make, tmp_path: Path, applied: list[tuple[str, str]]):
    engine = make(f"sqlite:///{tmp_path / 'legacy.db'}")
    with engine.begin() as c:
        c.exec_driver_sql("CREATE TABLE widgets (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
        c.exec_driver_sql(
            "CREATE TABLE schema_migrations (version VARCHAR(4) PRIMARY KEY, name VARCHAR(255))"
        )
        for version, name in applied:
            c.execute(text("INSERT INTO schema_migrations VALUES (:v, :n)"), {"v": version, "n": name})
    return engine


# -- adopt ------------------------------------------------------------------


def test_adopt_marks_legacy_versions_without_running_them(engines, tmp_path):
    folder = _sql_folder(tmp_path, FILES)
    engine = _legacy_db(engines, tmp_path, [("0001", "0001_baseline.sql"), ("0002", "0002_widgets.sql")])
    runner = MigrationRunner(load_sql_directory(folder, dialect="sqlite"))
    with engine.connect() as c:
        assert runner.adopt(c) == (1, 2)
    with engine.connect() as c:
        assert [m.version for m in runner.pending(c)] == [4]
    with engine.connect() as c:
        assert runner.apply(c) == (4,)  # 0002 was not re-run (the table already existed)
    with engine.connect() as c:
        assert "quantity" in {col["name"] for col in inspect(c).get_columns("widgets")}


def test_adopt_runs_only_once(engines, tmp_path):
    folder = _sql_folder(tmp_path, FILES)
    engine = _legacy_db(engines, tmp_path, [("0001", "0001_baseline.sql")])
    runner = MigrationRunner(load_sql_directory(folder, dialect="sqlite"))
    with engine.connect() as c:
        runner.adopt(c)
    with engine.connect() as c, pytest.raises(ConfigurationError, match="adopt runs only once"):
        runner.adopt(c)


@pytest.mark.parametrize(
    ("applied", "message"),
    [
        ([("0001", "0001_baseline.sql"), ("0004", "0004_quantity.sql")], "first revisions"),
        ([("0001", "0001_baseline.sql"), ("0003", "0003_other.sql")], "missing from this manifest"),
        ([("0001", "0001_renamed.sql")], "recorded as"),
        ([("v1", "0001_baseline.sql")], "Unreadable version"),
    ],
)
def test_adopt_refuses_a_history_that_does_not_match(engines, tmp_path, applied, message):
    folder = _sql_folder(tmp_path, FILES)
    engine = _legacy_db(engines, tmp_path, applied)
    runner = MigrationRunner(load_sql_directory(folder, dialect="sqlite"))
    with engine.connect() as c, pytest.raises(ConfigurationError, match=message):
        runner.adopt(c)
    with engine.connect() as c:
        assert not inspect(c).has_table("krossdb_schema_migrations")


def test_adopt_can_skip_the_name_check_and_needs_the_legacy_table(engines, tmp_path):
    folder = _sql_folder(tmp_path, FILES)
    engine = _legacy_db(engines, tmp_path, [("0001", "anything")])
    runner = MigrationRunner(load_sql_directory(folder, dialect="sqlite"))
    with engine.connect() as c, pytest.raises(ConfigurationError, match="not found"):
        runner.adopt(c, legacy_table="nope")
    with engine.connect() as c:
        assert runner.adopt(c, name_column=None) == (1,)


def test_cli_adopt(engines, tmp_path):
    folder = _sql_folder(tmp_path, FILES)
    _legacy_db(engines, tmp_path, [("0001", "0001_baseline.sql"), ("0002", "0002_widgets.sql")])
    config = tmp_path / "krossdb.yaml"
    config.write_text(yaml.safe_dump({"connections": [{
        "name": "primary", "kind": "sqlite",
        "nodes": [{"dsn": f"sqlite+aiosqlite:///{tmp_path / 'legacy.db'}", "role": "master"}],
    }]}), encoding="utf-8")
    result = CliRunner().invoke(app, ["adopt", "--connection", "primary", "--manifest", str(folder), "-c", str(config)])
    assert result.exit_code == 0, result.output
    assert "[1, 2]" in result.output
    again = CliRunner().invoke(app, ["adopt", "--connection", "primary", "--manifest", str(folder), "-c", str(config)])
    assert again.exit_code == 1


# -- apply_schema(skip_blocked=True) -----------------------------------------


def test_apply_schema_can_skip_blocked_changes(engines, tmp_path):
    engine = engines(f"sqlite:///{tmp_path / 'db.sqlite'}")
    with engine.begin() as c:
        c.exec_driver_sql("CREATE TABLE widgets (id INTEGER PRIMARY KEY, name TEXT, legacy_note TEXT)")
    metadata = MetaData()
    Table("widgets", metadata, Column("id", Integer, primary_key=True), Column("name", String),
          Column("color", String, nullable=True))
    Table("gadgets", metadata, Column("id", Integer, primary_key=True))
    with engine.begin() as c, pytest.raises(UnsupportedOperationError):
        apply_schema(c, metadata)
    with engine.begin() as c:
        plan = apply_schema(c, metadata, skip_blocked=True)
    assert ("widgets", "legacy_note") in [(b.table, b.name) for b in plan.blocked]
    with engine.connect() as c:
        inspector = inspect(c)
        assert inspector.has_table("gadgets")
        columns = {col["name"] for col in inspector.get_columns("widgets")}
    assert {"color", "legacy_note"} <= columns  # added the new one, kept the unmanaged one


# -- bootstrap / ensure_database ---------------------------------------------


async def test_bootstrap_creates_then_is_a_no_op(tmp_path):
    schema = tmp_path / "schema.yaml"
    schema.write_text(yaml.safe_dump({"tables": [{"name": "gadgets", "columns": [
        {"name": "id", "type": "integer", "primary_key": True},
        {"name": "label", "type": "string"},
    ]}]}), encoding="utf-8")
    folder = _sql_folder(tmp_path, FILES)
    dsn = f"sqlite+aiosqlite:///{tmp_path / 'new.db'}"

    first = await bootstrap(dsn, schema=schema, migrations=folder, create_database=True)
    assert first.database_created is True
    assert [c.table for c in first.schema_changes] == ["gadgets"]
    assert first.applied_versions == (1, 2, 4)

    second = await bootstrap(dsn, schema=schema, migrations=folder, create_database=True)
    assert second.database_created is False
    assert second.schema_changes == ()
    assert second.applied_versions == ()
    # widgets comes from the SQL files, not the schema: not managed, so not a blocked drop
    assert second.skipped_changes == ()


async def test_ensure_database_sqlite_and_unsupported(tmp_path):
    assert await ensure_database("sqlite+aiosqlite:///:memory:") is False
    path = tmp_path / "x.db"
    assert await ensure_database(f"sqlite+aiosqlite:///{path}") is True
    assert path.exists()
    assert await ensure_database(f"sqlite+aiosqlite:///{path}") is False
    with pytest.raises(UnsupportedOperationError):
        await ensure_database("mysql+asyncmy://u:p@localhost/db")


# -- separate() ---------------------------------------------------------------


async def test_separate_commits_even_when_the_unit_of_work_rolls_back(tmp_path):
    config = ConnectionConfig(name="db", kind=DatabaseKind.SQLITE,
                              nodes=[NodeConfig(dsn=f"sqlite+aiosqlite:///{tmp_path / 's.db'}")])
    async with DatabaseFactory([config]) as factory:
        adapter = factory.get("db")
        async with adapter.acquire() as s:
            await s.execute(text("CREATE TABLE log (id INTEGER PRIMARY KEY, note TEXT)"))

        with pytest.raises(RuntimeError):
            async with SQLAlchemyUnitOfWork(adapter):
                # SQLite has one writer: write separately before the outer transaction writes.
                async with adapter.separate() as session:
                    await session.execute(text("INSERT INTO log VALUES (1, 'kept')"))
                assert adapter.in_unit_of_work  # back on the Unit of Work's session
                async with adapter.acquire() as session:
                    await session.execute(text("INSERT INTO log VALUES (2, 'rolled back')"))
                raise RuntimeError("fail")

        with pytest.raises(KrossDBError):
            async with adapter.separate() as session:
                await session.execute(text("INSERT INTO log VALUES (3, 'rolled back too')"))
                await session.execute(text("INSERT INTO missing_table VALUES (1)"))

        async with adapter.acquire() as session:
            rows = (await session.execute(text("SELECT id, note FROM log"))).all()
        assert [tuple(r) for r in rows] == [(1, "kept")]
        assert not adapter.in_unit_of_work


# -- timeouts -------------------------------------------------------------------


def test_timeouts_are_postgres_only_and_formatted():
    config = ConnectionConfig(
        name="pg", kind=DatabaseKind.POSTGRESQL,
        nodes=[NodeConfig(dsn="postgresql+asyncpg://u:p@h/db")],
        statement_timeout_seconds=30, lock_timeout_seconds=0.5,
    )
    assert config.transaction_settings == {"statement_timeout": "30000ms", "lock_timeout": "500ms"}
    with pytest.raises(ValueError, match="only supported on PostgreSQL"):
        ConnectionConfig(name="s", kind=DatabaseKind.SQLITE,
                         nodes=[NodeConfig(dsn="sqlite+aiosqlite:///:memory:")],
                         statement_timeout_seconds=1)


@pytest.mark.parametrize("sqlstate", ["57014", "55P03"])
def test_statement_and_lock_timeouts_are_query_errors(sqlstate):
    error = OperationalError("SELECT pg_sleep(9)", {}, SimpleNamespace(sqlstate=sqlstate))
    assert isinstance(translate_sync(error), QueryTimeoutError)
    lost = OperationalError("SELECT 1", {}, SimpleNamespace(sqlstate="08006"))
    assert not isinstance(translate_sync(lost), QueryTimeoutError)


def test_skip_blocked_leaves_a_changed_index_with_the_same_name_alone(engines):
    from sqlalchemy import Column, Index, Integer, MetaData, Table, inspect, text

    from krossdb.migrations import apply_schema

    engine = engines("sqlite://")
    with engine.begin() as connection:
        connection.execute(text("CREATE TABLE items (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)"))
        connection.execute(text("CREATE INDEX ix_items_key ON items (a)"))
    metadata = MetaData()
    Table("items", metadata, Column("id", Integer, primary_key=True),
          Column("a", Integer), Column("b", Integer), Index("ix_items_key", "b"))
    with engine.begin() as connection:
        plan = apply_schema(connection, metadata, skip_blocked=True)
    blocked = {(c.operation, c.name) for c in plan.blocked}
    assert {("DropIndexOp", "ix_items_key"), ("CreateIndexOp", "ix_items_key")} <= blocked
    with engine.connect() as connection:
        indexes = inspect(connection).get_indexes("items")
    assert [i["column_names"] for i in indexes if i["name"] == "ix_items_key"] == [["a"]]


_EXAMPLE_MANIFEST = Path(__file__).resolve().parents[2] / "examples" / "migrations.yaml"


async def test_bootstrap_replays_schema_snapshots_before_the_latest_schema(tmp_path):
    manifest = _EXAMPLE_MANIFEST
    latest = yaml.safe_load(manifest.read_text(encoding="utf-8"))["migrations"][-1]["schema"]
    schema = tmp_path / "schema.yaml"
    schema.write_text(yaml.safe_dump(latest), encoding="utf-8")
    dsn = f"sqlite+aiosqlite:///{tmp_path / 'snap.db'}"

    first = await bootstrap(dsn, schema=schema, migrations=manifest, create_database=True)
    assert first.applied_versions == (1, 2)
    assert first.schema_changes == ()
    assert first.skipped_changes == ()

    second = await bootstrap(dsn, schema=schema, migrations=manifest)
    assert second.applied_versions == ()
    assert second.schema_changes == ()
