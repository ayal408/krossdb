"""Generic schema planning, versioned migrations and optional Alembic wiring.

See :mod:`krossdb.migrations.support` for the ``env.py`` helper, and
``krossdb schema init-migrations`` for scaffolding a starter Alembic project.
Schema planning and numbered manifests require the ``migrations`` extra.
"""

from __future__ import annotations

from krossdb.migrations.bootstrap import BootstrapResult, bootstrap, ensure_database
from krossdb.migrations.diff import SqlDiff, SqlStatement, diff_sql, next_revision_path
from krossdb.migrations.planner import SchemaChange, SchemaPlan, apply_schema, plan_schema
from krossdb.migrations.runner import (
    MigrationRunner,
    MigrationSpec,
    load_migrations,
    load_sql_directory,
)
from krossdb.migrations.support import configure, sync_dsn_from_async

__all__ = [
    "BootstrapResult", "MigrationRunner", "MigrationSpec", "SchemaChange", "SchemaPlan",
    "SqlDiff", "SqlStatement", "apply_schema", "bootstrap", "configure", "diff_sql", "ensure_database",
    "load_migrations", "load_sql_directory", "next_revision_path", "plan_schema", "sync_dsn_from_async",
]
