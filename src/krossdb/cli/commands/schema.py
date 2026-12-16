"""`krossdb schema` — apply SQLAlchemy metadata and scaffold Alembic migrations."""

from __future__ import annotations

import asyncio
import importlib
import json
from dataclasses import asdict
from pathlib import Path
from typing import Any

import typer

app = typer.Typer(no_args_is_help=True)


@app.command("create")
def create(
    connection: str = typer.Option(..., "--connection", help="Name of the relational connection to target"),
    metadata_path: str | None = typer.Option(
        None,
        "--metadata",
        help="Import path to a sqlalchemy.MetaData instance, e.g. 'myapp.db:metadata'",
    ),
    schema_path: Path | None = typer.Option(
        None,
        "--schema",
        help="Path to a declarative YAML/JSON table schema (see krossdb.schema). "
        "Alternative to --metadata; exactly one of the two must be given.",
    ),
    config: Path = typer.Option(Path("krossdb.yaml"), "--config", "-c", help="Path to the connection config file"),
) -> None:
    """Create every table declared on the given SQLAlchemy ``MetaData`` — or declarative schema file."""

    if not config.exists():
        typer.secho(f"Config file not found: {config}", fg=typer.colors.RED)
        raise typer.Exit(code=1)

    if bool(metadata_path) == bool(schema_path):
        typer.secho("Pass exactly one of --metadata or --schema", fg=typer.colors.RED)
        raise typer.Exit(code=1)

    routines: tuple[str, ...] = ()
    if schema_path is not None:
        from krossdb.core.exceptions import KrossDBError
        from krossdb.schema import build_metadata, load_schema_config, load_schema_routines

        try:
            metadata = build_metadata(load_schema_config(schema_path))
            routines = load_schema_routines(schema_path)
        except KrossDBError as exc:
            typer.secho(str(exc), fg=typer.colors.RED)
            raise typer.Exit(code=1) from exc
    else:
        assert metadata_path is not None
        module_path, _, attr = metadata_path.partition(":")
        if not attr:
            typer.secho("--metadata must be in the form 'module.path:attribute_name'", fg=typer.colors.RED)
            raise typer.Exit(code=1)

        module = importlib.import_module(module_path)
        metadata = getattr(module, attr)

    asyncio.run(_create_all(config, connection, metadata, routines))


async def _create_all(
    config_path: Path, connection_name: str, metadata: Any, routines: tuple[str, ...] = ()
) -> None:
    import yaml

    from krossdb.core.config import ConnectionConfig
    from krossdb.factory.db_factory import DatabaseFactory

    raw = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    configs = [ConnectionConfig.model_validate(c) for c in raw.get("connections", [])]

    async with DatabaseFactory(configs) as factory:
        adapter = factory.get(connection_name)
        async with adapter.acquire() as session:
            dialect = session.bind.dialect.name
            if routines and dialect != "postgresql":
                typer.secho(
                    f"The schema has functions/triggers, which need PostgreSQL (not {dialect})",
                    fg=typer.colors.RED,
                )
                raise typer.Exit(code=1)

            def _create(sync_session: Any) -> None:
                conn = sync_session.connection()
                metadata.create_all(conn)
                # Same transaction as the tables: functions first, then triggers.
                for statement in routines:
                    conn.exec_driver_sql(statement)

            await session.run_sync(_create)
            await session.commit()

    typer.secho(
        f"Created {len(metadata.tables)} table(s) on {connection_name!r}", fg=typer.colors.GREEN
    )


@app.command("init-migrations")
def init_migrations(
    connection: str = typer.Option(
        ..., "--connection", help="Name of the relational connection to target"
    ),
    metadata_path: str = typer.Option(
        ...,
        "--metadata",
        help="Import path to a sqlalchemy.MetaData instance, e.g. 'myapp.db:metadata'",
    ),
    config: Path = typer.Option(
        Path("krossdb.yaml"), "--config", "-c", help="Path to the connection config file"
    ),
    directory: Path = typer.Option(
        Path("."),
        "--directory",
        "-d",
        help="Project root to scaffold into (alembic.ini + alembic/ are created here)",
    ),
    force: bool = typer.Option(False, "--force", help="Overwrite existing files"),
) -> None:
    """Scaffold a starter Alembic project pre-wired to krossdb's own config.

    Alembic's own CLI (``alembic revision --autogenerate``, ``alembic upgrade
    head``, ...) remains the day-to-day tool; this only replaces its default
    ``env.py``/``alembic.ini`` boilerplate with one that reads krossdb.yaml.
    """

    from krossdb.migrations.templates import SCRIPT_PY_MAKO, render_alembic_ini, render_env_py

    _, _, attr = metadata_path.partition(":")
    if not attr:
        typer.secho(
            "--metadata must be in the form 'module.path:attribute_name'", fg=typer.colors.RED
        )
        raise typer.Exit(code=1)

    alembic_dir = directory / "alembic"
    ini_path = directory / "alembic.ini"
    versions_dir = alembic_dir / "versions"

    targets = {
        ini_path: render_alembic_ini(alembic_dir="alembic", connection=connection),
        alembic_dir / "env.py": render_env_py(
            metadata_path=metadata_path, connection=connection, config_path=str(config)
        ),
        alembic_dir / "script.py.mako": SCRIPT_PY_MAKO,
    }

    existing = [path for path in targets if path.exists()]
    if existing and not force:
        names = ", ".join(str(path) for path in existing)
        typer.secho(f"Already exists (pass --force to overwrite): {names}", fg=typer.colors.RED)
        raise typer.Exit(code=1)

    versions_dir.mkdir(parents=True, exist_ok=True)
    (versions_dir / ".gitkeep").touch(exist_ok=True)
    for path, content in targets.items():
        path.write_text(content, encoding="utf-8")

    typer.secho(
        f"Scaffolded Alembic project in {directory / 'alembic'} (+ {ini_path})",
        fg=typer.colors.GREEN,
    )


@app.command("plan")
def plan(
    connection: str = typer.Option(..., "--connection"),
    schema_path: Path = typer.Option(..., "--schema"),
    config: Path = typer.Option(Path("krossdb.yaml"), "--config", "-c"),
) -> None:
    """Read-only comparison of the current database and a declarative schema."""
    from krossdb.core.exceptions import KrossDBError

    try:
        asyncio.run(_migration_command(config, connection, schema_path, manifest=False, dry_run=True))
    except KrossDBError as exc:
        typer.secho(str(exc), fg=typer.colors.RED)
        raise typer.Exit(code=1) from exc


@app.command("migrate")
def migrate(
    connection: str = typer.Option(..., "--connection"),
    manifest: Path = typer.Option(
        ...,
        "--manifest",
        help="Project-owned numbered migration YAML/JSON, or a folder of NNNN_name.sql files",
    ),
    config: Path = typer.Option(Path("krossdb.yaml"), "--config", "-c"),
    dry_run: bool = typer.Option(False, "--dry-run", help="List pending revisions without changing the database"),
) -> None:
    """Apply pending revisions atomically, with history checks and a database lock."""
    from krossdb.core.exceptions import KrossDBError

    try:
        asyncio.run(_migration_command(config, connection, manifest, manifest=True, dry_run=dry_run))
    except KrossDBError as exc:
        typer.secho(str(exc), fg=typer.colors.RED)
        raise typer.Exit(code=1) from exc


async def _migration_command(
    config: Path, connection_name: str, path: Path, *, manifest: bool, dry_run: bool,
) -> None:
    from sqlalchemy.ext.asyncio import create_async_engine

    from krossdb.core.exception_mapper import translate_exceptions
    from krossdb.migrations import MigrationRunner, load_migrations, plan_schema
    from krossdb.migrations.support import _load_master_dsn
    from krossdb.schema import build_metadata, load_schema_config

    engine = create_async_engine(_load_master_dsn(config, connection_name))
    blocked = False
    try:
        with translate_exceptions(op="schema_migration"):
            if manifest:
                migration_runner = MigrationRunner(
                    load_migrations(path, dialect=engine.dialect.name)
                )
                if dry_run:
                    async with engine.connect() as conn:
                        pending = await conn.run_sync(migration_runner.pending)
                    typer.echo(json.dumps([m.model_dump(mode="json", by_alias=True) for m in pending], indent=2))
                else:
                    applied = await migration_runner.apply_async(engine)
                    typer.echo(f"Applied revisions: {list(applied)}")
            else:
                metadata = build_metadata(load_schema_config(path))
                async with engine.connect() as conn:
                    schema_plan = await conn.run_sync(lambda c: plan_schema(c, metadata))
                typer.echo(json.dumps([asdict(change) for change in schema_plan.changes], indent=2))
                blocked = bool(schema_plan.blocked)
    finally:
        await engine.dispose()
    if blocked:
        raise typer.Exit(code=2)


@app.command("adopt")
def adopt(
    connection: str = typer.Option(..., "--connection"),
    manifest: Path = typer.Option(
        ..., "--manifest", help="The migration folder (NNNN_name.sql) or YAML/JSON manifest"
    ),
    legacy_table: str = typer.Option(
        "schema_migrations", "--legacy-table", help="Table where the previous runner recorded applied versions"
    ),
    version_column: str = typer.Option("version", "--version-column"),
    name_column: str = typer.Option(
        "name", "--name-column", help="Recorded file name to cross-check; pass '' to skip the check"
    ),
    config: Path = typer.Option(Path("krossdb.yaml"), "--config", "-c"),
) -> None:
    """One-time takeover: mark the revisions another runner already applied as applied.

    Run once per existing database, before the first `schema migrate` or
    `schema bootstrap`. Nothing in the revisions is executed.
    """
    from krossdb.core.exceptions import KrossDBError

    async def _run() -> tuple[int, ...]:
        from sqlalchemy.ext.asyncio import create_async_engine

        from krossdb.migrations import MigrationRunner, load_migrations
        from krossdb.migrations.support import _load_master_dsn

        engine = create_async_engine(_load_master_dsn(config, connection))
        try:
            runner = MigrationRunner(load_migrations(manifest, dialect=engine.dialect.name))
            return await runner.adopt_async(
                engine,
                legacy_table=legacy_table,
                version_column=version_column,
                name_column=name_column or None,
            )
        finally:
            await engine.dispose()

    try:
        adopted = asyncio.run(_run())
    except KrossDBError as exc:
        typer.secho(str(exc), fg=typer.colors.RED)
        raise typer.Exit(code=1) from exc
    typer.secho(f"Adopted revisions: {list(adopted)}", fg=typer.colors.GREEN)


@app.command("bootstrap")
def bootstrap_command(
    connection: str = typer.Option(..., "--connection"),
    schema_path: Path | None = typer.Option(
        None, "--schema", help="Declarative schema (YAML/JSON or section-list db_config.json)"
    ),
    manifest: Path | None = typer.Option(
        None, "--manifest", help="Migration folder (NNNN_name.sql) or YAML/JSON manifest"
    ),
    create_database: bool = typer.Option(
        False, "--create-database", help="Create the database first if it doesn't exist"
    ),
    config: Path = typer.Option(Path("krossdb.yaml"), "--config", "-c"),
) -> None:
    """Startup in one step: create the database, add what the schema is missing, run migrations."""
    from krossdb.core.exceptions import KrossDBError
    from krossdb.migrations import bootstrap
    from krossdb.migrations.support import _load_master_dsn

    try:
        result = asyncio.run(bootstrap(
            _load_master_dsn(config, connection),
            schema=schema_path,
            migrations=manifest,
            create_database=create_database,
        ))
    except KrossDBError as exc:
        typer.secho(str(exc), fg=typer.colors.RED)
        raise typer.Exit(code=1) from exc
    typer.echo(json.dumps({
        "database_created": result.database_created,
        "schema_changes": [asdict(c) for c in result.schema_changes],
        "skipped_changes": [asdict(c) for c in result.skipped_changes],
        "routines": result.routines,
        "applied_versions": list(result.applied_versions),
    }, indent=2))
