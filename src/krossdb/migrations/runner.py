"""Project-owned numbered migrations, with checksums, locking and atomic history."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Sequence
from pathlib import Path
from typing import Any, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator
from sqlalchemy import (
    Column,
    DateTime,
    Integer,
    MetaData,
    String,
    Table,
    func,
    inspect,
    select,
    text,
)
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import AsyncEngine

from krossdb.core.exception_mapper import translate_exceptions
from krossdb.core.exceptions import (
    ConfigurationError,
    TransactionAlreadyActiveError,
    UnsupportedOperationError,
)
from krossdb.migrations.planner import apply_schema
from krossdb.schema import SchemaConfig, build_metadata

_HISTORY_NAME = "krossdb_schema_migrations"
_LOCK_KEY = 648235683421


class MigrationSpec(BaseModel):
    """One immutable project revision. SQL is trusted, developer-authored SQL.

    Statements run before the optional schema snapshot, allowing a backfill
    before adding a required constraint. Each SQL item is one driver statement.
    Backend-specific SQL must declare its dialect explicitly.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    version: int = Field(gt=0, strict=True)
    name: str = Field(min_length=1, max_length=255)
    dialect: str | None = None
    sql: tuple[str, ...] = ()
    schema_config: SchemaConfig | None = Field(default=None, alias="schema")

    @model_validator(mode="after")
    def _validate_operations(self) -> Self:
        if not self.name.strip() or (not self.sql and self.schema_config is None):
            raise ValueError("Migration requires a name and SQL or a schema")
        if self.sql and self.dialect not in {"postgresql", "sqlite"}:
            raise ValueError("SQL migrations must declare dialect: postgresql or sqlite")
        for statement in self.sql:
            if not statement.strip():
                raise ValueError("SQL statements cannot be empty")
        if self.schema_config and any(t.name == _HISTORY_NAME for t in self.schema_config.tables):
            raise ValueError(f"{_HISTORY_NAME} is reserved for migration history")
        return self

    @property
    def checksum(self) -> str:
        # Hash authored fields, so future library fields with defaults do not
        # invalidate the checksums of unchanged project revision files.
        payload = json.dumps(self.model_dump(mode="json", by_alias=True, exclude_unset=True), sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(payload.encode()).hexdigest()


class MigrationManifest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    migrations: list[MigrationSpec]


_SQL_FILE_NAME = re.compile(r"^(\d+)_([A-Za-z0-9_-]+)\.sql$")


def _split_sql(text_: str) -> tuple[str, ...]:
    try:
        import sqlparse
    except ImportError as exc:
        raise ConfigurationError("Install krossdb[migrations] for SQL migrations") from exc
    statements = []
    for statement in sqlparse.split(text_):
        # Drop comment-only fragments (e.g. a trailing "-- end" after the last ';').
        if sqlparse.format(statement, strip_comments=True).strip().rstrip(";").strip():
            statements.append(statement.strip().rstrip(";").strip())
    return tuple(statements)


def load_sql_directory(path: str | Path, *, dialect: str) -> list[MigrationSpec]:
    """Load a folder of ``NNNN_name.sql`` files as numbered SQL revisions.

    The number before the first underscore is the version (``0001_init.sql`` is
    version 1) and the rest is the name. Each file may hold several statements;
    they run in order, in the runner's single transaction, and the file's
    statements are part of its checksum, so editing an applied file is caught.
    Badly named files and duplicate versions are rejected rather than skipped.
    """

    folder = Path(path)
    if not folder.is_dir():
        raise ConfigurationError(f"Migration folder not found: {folder}")
    by_version: dict[int, MigrationSpec] = {}
    for file_path in sorted(folder.glob("*.sql")):
        match = _SQL_FILE_NAME.match(file_path.name)
        if match is None:
            raise ConfigurationError(
                f"Invalid migration file name {file_path.name!r}: expected NNNN_name.sql"
            )
        version = int(match.group(1))
        if version in by_version:
            raise ConfigurationError(
                f"Duplicate migration version {version}: {file_path.name} and "
                f"{by_version[version].name}.sql"
            )
        try:
            statements = _split_sql(file_path.read_text(encoding="utf-8"))
            by_version[version] = MigrationSpec(
                version=version, name=match.group(2), dialect=dialect, sql=statements
            )
        except ConfigurationError:
            raise
        except Exception as exc:
            raise ConfigurationError(f"Invalid migration file {file_path.name}: {exc}", cause=exc) from exc
    return [by_version[v] for v in sorted(by_version)]


def load_migrations(path: str | Path, *, dialect: str | None = None) -> list[MigrationSpec]:
    """Load a project-owned JSON/YAML manifest, without importing application code.

    ``path`` may also be a folder of ``NNNN_name.sql`` files (see
    :func:`load_sql_directory`); ``dialect`` (``postgresql`` or ``sqlite``) is
    then required, since plain SQL files can't declare it themselves.
    """
    import yaml

    file_path = Path(path)
    if file_path.is_dir():
        if dialect is None:
            raise ConfigurationError("Loading a folder of .sql migrations requires a dialect")
        return load_sql_directory(file_path, dialect=dialect)
    try:
        content = file_path.read_text(encoding="utf-8")
        raw = yaml.safe_load(content) if file_path.suffix.lower() in {".yml", ".yaml"} else json.loads(content)
        return MigrationManifest.model_validate(raw).migrations
    except Exception as exc:
        raise ConfigurationError(f"Invalid migration manifest {file_path}: {exc}", cause=exc) from exc


class MigrationRunner:
    """One version stream per database; accepts no application/domain definitions.

    ``pending`` is read-only. ``apply`` requires an idle SQLAlchemy Connection
    and owns a single transaction for all pending revisions plus their history.
    PostgreSQL uses a transaction advisory lock; SQLite uses BEGIN IMMEDIATE.
    MySQL's implicit DDL commits cannot provide this guarantee: use Alembic there.
    """

    def __init__(self, migrations: Sequence[MigrationSpec], *, lock_timeout_ms: int = 30_000) -> None:
        if lock_timeout_ms <= 0:
            raise ConfigurationError("lock_timeout_ms must be positive")
        self.migrations = tuple(migrations)
        versions = [m.version for m in migrations]
        if versions != sorted(set(versions)):
            raise ConfigurationError("Migration versions must be unique and increasing")
        self.lock_timeout_ms = lock_timeout_ms
        self.history = Table(
            _HISTORY_NAME, MetaData(),
            Column("version", Integer, primary_key=True),
            Column("name", String(255), nullable=False),
            Column("checksum", String(64), nullable=False),
            Column("applied_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
        )

    def pending(self, connection: Connection) -> tuple[MigrationSpec, ...]:
        """Read history and validate its exact prefix/checksums; never create tables."""
        with translate_exceptions(op="migration_plan"):
            rows = []
            if inspect(connection).has_table(_HISTORY_NAME):
                rows = list(connection.execute(select(self.history).order_by(self.history.c.version)).mappings())
            if len(rows) > len(self.migrations):
                raise ConfigurationError("Database has migrations missing from this manifest")
            for row, migration in zip(rows, self.migrations, strict=False):
                if row["version"] != migration.version or row["checksum"] != migration.checksum:
                    raise ConfigurationError(f"Migration history mismatch at version {row['version']}; restore the original manifest")
            pending = self.migrations[len(rows):]
            for migration in pending:
                if migration.dialect and migration.dialect != connection.dialect.name:
                    raise UnsupportedOperationError(f"Migration {migration.version} requires {migration.dialect}")
            return pending

    @staticmethod
    def _validate_sql(statement: str) -> None:
        try:
            import sqlparse
        except ImportError as exc:
            raise ConfigurationError("Install krossdb[migrations] for SQL migrations") from exc
        parsed: Any = sqlparse.parse(statement)
        if len(parsed) != 1:
            raise ConfigurationError("Each sql entry must contain exactly one statement")
        first = parsed[0].token_first(skip_cm=True)
        keyword = re.match(r"[A-Za-z]+", first.value) if first else None
        if keyword is None or keyword.group().upper() in {
            "BEGIN", "START", "COMMIT", "END", "ROLLBACK", "SAVEPOINT", "RELEASE",
            "ABORT", "PREPARE", "VACUUM", "ATTACH", "DETACH", "PRAGMA",
        }:
            raise ConfigurationError("Transaction control and nontransactional SQL are not allowed in migrations")

    def apply(self, connection: Connection) -> tuple[int, ...]:
        """Recheck history after acquiring the lock; commit only after every revision succeeds."""
        if connection.in_transaction():
            raise TransactionAlreadyActiveError("Use an idle connection; the migration runner owns its transaction")
        dialect = connection.dialect.name
        if dialect not in {"postgresql", "sqlite"}:
            raise UnsupportedOperationError("Atomic migrations support PostgreSQL and SQLite; use Alembic for other dialects")
        dbapi = connection.connection.dbapi_connection
        if dialect == "postgresql" and getattr(dbapi, "autocommit", False):
            raise ConfigurationError("Migrations cannot use AUTOCOMMIT")
        if dialect == "postgresql" and connection.get_isolation_level() != "READ COMMITTED":
            raise ConfigurationError("Use READ COMMITTED so history is refreshed after acquiring the migration lock")
        # Validate every statement before executing any revision.
        for migration in self.migrations:
            for statement in migration.sql:
                self._validate_sql(statement)
        with translate_exceptions(op="migrate"), connection.begin():
            if dialect == "postgresql":
                connection.execute(text("SELECT set_config('lock_timeout', :timeout, true)"), {"timeout": f"{self.lock_timeout_ms}ms"})
                connection.execute(text("SELECT pg_advisory_xact_lock(:key)"), {"key": _LOCK_KEY})
            else:
                # Explicit BEGIN is essential: sqlite3's legacy mode otherwise
                # autocommits DDL, even inside SQLAlchemy's logical transaction.
                connection.exec_driver_sql("BEGIN IMMEDIATE")
            pending = self.pending(connection)
            if not pending:
                return ()
            self.history.create(connection, checkfirst=True)
            for migration in pending:
                for statement in migration.sql:
                    connection.exec_driver_sql(statement)
                if migration.schema_config:
                    apply_schema(connection, build_metadata(migration.schema_config))
                connection.execute(self.history.insert().values(
                    version=migration.version, name=migration.name, checksum=migration.checksum,
                ))
            return tuple(m.version for m in pending)

    def adopt(
        self,
        connection: Connection,
        *,
        legacy_table: str = "schema_migrations",
        version_column: str = "version",
        name_column: str | None = "name",
    ) -> tuple[int, ...]:
        """One-time takeover of a database whose migrations another runner already applied.

        Reads the versions recorded in ``legacy_table`` (for example the
        ``schema_migrations`` table of a hand-written runner, where versions may
        be strings such as ``"0002"``) and records the same revisions of this
        manifest as applied in ``krossdb_schema_migrations``, with their current
        checksums, without executing them. After that, :meth:`apply` runs only
        the revisions that came later.

        The applied versions must be exactly the first revisions of this
        manifest; a gap, an unknown version or (when ``name_column`` is given) a
        recorded name that doesn't match the file is refused, so nothing is
        marked applied by mistake. Refused too when krossdb history already has
        rows. Returns the adopted versions. Same transaction and lock as
        :meth:`apply`.
        """
        if connection.in_transaction():
            raise TransactionAlreadyActiveError("Use an idle connection; adopt owns its transaction")
        dialect = connection.dialect.name
        with translate_exceptions(op="migration_adopt"), connection.begin():
            if dialect == "postgresql":
                connection.execute(text("SELECT set_config('lock_timeout', :timeout, true)"), {"timeout": f"{self.lock_timeout_ms}ms"})
                connection.execute(text("SELECT pg_advisory_xact_lock(:key)"), {"key": _LOCK_KEY})
            elif dialect == "sqlite":
                connection.exec_driver_sql("BEGIN IMMEDIATE")
            inspector = inspect(connection)
            if inspector.has_table(_HISTORY_NAME) and connection.execute(select(self.history.c.version).limit(1)).first():
                raise ConfigurationError(f"{_HISTORY_NAME} already has history; adopt runs only once")
            if not inspector.has_table(legacy_table):
                raise ConfigurationError(f"Legacy migration table {legacy_table!r} not found")
            legacy = Table(legacy_table, MetaData(), autoload_with=connection)
            for column in (version_column, name_column):
                if column is not None and column not in legacy.c:
                    raise ConfigurationError(f"Column {column!r} not found in {legacy_table!r}")
            columns = [legacy.c[version_column]] + ([legacy.c[name_column]] if name_column else [])
            recorded: dict[int, str | None] = {}
            for row in connection.execute(select(*columns)):
                try:
                    version = int(str(row[0]).strip())
                except ValueError:
                    raise ConfigurationError(f"Unreadable version {row[0]!r} in {legacy_table!r}") from None
                recorded[version] = str(row[1]) if name_column else None
            known = {m.version: m for m in self.migrations}
            unknown = sorted(set(recorded) - set(known))
            if unknown:
                raise ConfigurationError(f"{legacy_table} has versions missing from this manifest: {unknown}")
            adopted = self.migrations[:len(recorded)]
            if {m.version for m in adopted} != set(recorded):
                expected = [m.version for m in adopted]
                raise ConfigurationError(
                    f"{legacy_table} must hold exactly the first revisions of the manifest "
                    f"(expected {expected}, found {sorted(recorded)})"
                )
            for migration in adopted:
                name = recorded[migration.version]
                if name is not None and _legacy_name(name) != migration.name:
                    raise ConfigurationError(
                        f"Version {migration.version} is recorded as {name!r} but the manifest "
                        f"has {migration.name!r}"
                    )
            self.history.create(connection, checkfirst=True)
            for migration in adopted:
                connection.execute(self.history.insert().values(
                    version=migration.version, name=migration.name, checksum=migration.checksum,
                ))
            return tuple(m.version for m in adopted)

    async def adopt_async(self, engine: AsyncEngine, **options: Any) -> tuple[int, ...]:
        """:meth:`adopt` with an async SQLAlchemy engine."""
        async with engine.connect() as connection:
            return await connection.run_sync(lambda c: self.adopt(c, **options))

    async def apply_async(self, engine: AsyncEngine) -> tuple[int, ...]:
        """Use the same runner with an async SQLAlchemy engine and its native driver."""
        async with engine.connect() as connection:
            return await connection.run_sync(self.apply)


def _legacy_name(recorded: str) -> str:
    """``0002_stock_lots.sql`` (or ``stock_lots``) -> ``stock_lots``."""
    name = recorded.strip()
    if name.endswith(".sql"):
        name = name[:-4]
    match = re.match(r"^\d+_(.+)$", name)
    return match.group(1) if match else name


__all__ = ["MigrationRunner", "MigrationSpec", "load_migrations", "load_sql_directory"]

