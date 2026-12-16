"""Bring a database up to date at application startup, in one call.

:func:`bootstrap` does what a hand-written startup migration usually does:

1. optionally create the database itself when it doesn't exist yet;
2. under the migration lock and in one transaction, create missing tables and
   add missing columns, indexes, foreign keys and UNIQUE constraints from a
   declarative schema file (anything that would change or drop existing
   definitions is skipped and reported, never executed), then (re)create the
   schema file's PostgreSQL functions and triggers;
3. run the pending numbered SQL migrations with :class:`MigrationRunner`.

:func:`ensure_database` is step 1 on its own.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

import anyio
from sqlalchemy import text
from sqlalchemy.engine import Connection, make_url
from sqlalchemy.ext.asyncio import create_async_engine

from krossdb.core.exception_mapper import translate_exceptions
from krossdb.core.exceptions import ConfigurationError, UnsupportedOperationError
from krossdb.migrations.planner import SchemaChange, apply_schema
from krossdb.migrations.runner import _LOCK_KEY, MigrationRunner, load_migrations


@dataclass(frozen=True)
class BootstrapResult:
    """What :func:`bootstrap` changed."""

    database_created: bool = False
    schema_changes: tuple[SchemaChange, ...] = ()
    skipped_changes: tuple[SchemaChange, ...] = ()
    routines: int = 0
    applied_versions: tuple[int, ...] = field(default=())


async def ensure_database(dsn: str, *, maintenance_database: str = "postgres") -> bool:
    """Create the database named in ``dsn`` if it doesn't exist; return True if it was created.

    PostgreSQL connects to ``maintenance_database`` on the same server (with
    the same credentials) to check ``pg_database`` and run ``CREATE DATABASE``.
    SQLite creates the file on first connect, so this just reports whether the
    file was missing. Other backends raise :class:`UnsupportedOperationError`.
    """
    url = make_url(dsn)
    backend = url.get_backend_name()
    if backend == "sqlite":
        database = url.database
        if not database or database == ":memory:":
            return False
        if await anyio.Path(database).exists():
            return False
        engine = create_async_engine(dsn, hide_parameters=True)
        try:
            async with engine.connect() as connection:
                await connection.execute(text("SELECT 1"))
        finally:
            await engine.dispose()
        return True
    if backend != "postgresql":
        raise UnsupportedOperationError(f"ensure_database supports PostgreSQL and SQLite, not {backend}")
    name = url.database
    if not name:
        raise ConfigurationError("The DSN does not name a database")
    admin = create_async_engine(
        url.set(database=maintenance_database), isolation_level="AUTOCOMMIT", hide_parameters=True
    )
    try:
        with translate_exceptions(op="ensure_database"):
            async with admin.connect() as connection:
                exists = (await connection.execute(
                    text("SELECT 1 FROM pg_database WHERE datname = :name"), {"name": name}
                )).first()
                if exists:
                    return False
                quoted = '"' + name.replace('"', '""') + '"'
                await connection.exec_driver_sql(f"CREATE DATABASE {quoted}")
                return True
    finally:
        await admin.dispose()


def _schema_step(
    connection: Connection, schema_path: Path | None, lock_timeout_ms: int
) -> tuple[tuple[SchemaChange, ...], tuple[SchemaChange, ...], int]:
    from krossdb.schema import build_metadata, load_schema_config, load_schema_routines

    dialect = connection.dialect.name
    if dialect not in {"postgresql", "sqlite"}:
        raise UnsupportedOperationError("bootstrap supports PostgreSQL and SQLite")
    with connection.begin():
        if dialect == "postgresql":
            connection.execute(
                text("SELECT set_config('lock_timeout', :timeout, true)"),
                {"timeout": f"{lock_timeout_ms}ms"},
            )
            # Same lock as MigrationRunner, so concurrent startups take turns.
            connection.execute(text("SELECT pg_advisory_xact_lock(:key)"), {"key": _LOCK_KEY})
        else:
            connection.exec_driver_sql("BEGIN IMMEDIATE")
        if schema_path is None:
            return (), (), 0
        metadata = build_metadata(load_schema_config(schema_path))
        plan = apply_schema(connection, metadata, skip_blocked=True)
        routines = load_schema_routines(schema_path)
        if routines and dialect != "postgresql":
            raise UnsupportedOperationError("Functions and triggers in the schema need PostgreSQL")
        for statement in routines:
            connection.exec_driver_sql(statement)
        applied = tuple(change for change in plan.changes if change.automatic)
        return applied, plan.blocked, len(routines)


async def bootstrap(
    dsn: str,
    *,
    schema: str | Path | None = None,
    migrations: str | Path | None = None,
    create_database: bool = False,
    lock_timeout_ms: int = 30_000,
) -> BootstrapResult:
    """Create the database if asked, apply the declarative schema additively, then run migrations.

    ``schema`` is a declarative schema file (YAML/JSON, including the
    section-list ``db_config.json`` format with functions and triggers).
    ``migrations`` is a folder of ``NNNN_name.sql`` files or a YAML/JSON
    manifest. Either may be omitted. Safe to call on every startup: a second
    call changes nothing. Changes that would alter or drop existing
    definitions are returned in ``skipped_changes`` and never executed; put
    those in a numbered migration.

    Order: the schema step runs first so that SQL files can alter the tables
    it creates. When the manifest's revisions carry their own schema
    snapshots, the revisions run first and the schema step after them.
    """
    created = await ensure_database(dsn) if create_database else False
    engine = create_async_engine(dsn, hide_parameters=True)
    try:
        schema_path = Path(schema) if schema is not None else None
        runner = None
        if migrations is not None:
            runner = MigrationRunner(
                load_migrations(migrations, dialect=engine.dialect.name),
                lock_timeout_ms=lock_timeout_ms,
            )
        # Revisions that carry their own schema snapshots must replay before the
        # latest schema is applied, or an older snapshot sees the newer columns
        # as blocked drops.
        snapshots_first = runner is not None and any(
            spec.schema_config is not None for spec in runner.migrations
        )
        versions: tuple[int, ...] = ()
        if snapshots_first and runner is not None:
            versions = await runner.apply_async(engine)
        async with engine.connect() as connection:
            applied, skipped, routines = await connection.run_sync(
                lambda c: _schema_step(c, schema_path, lock_timeout_ms)
            )
        if runner is not None and not snapshots_first:
            versions = await runner.apply_async(engine)
    finally:
        await engine.dispose()
    return BootstrapResult(
        database_created=created,
        schema_changes=applied,
        skipped_changes=skipped,
        routines=routines,
        applied_versions=versions,
    )


__all__ = ["BootstrapResult", "bootstrap", "ensure_database"]
