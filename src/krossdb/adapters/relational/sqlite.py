"""SQLite adapter. DSNs should use the ``sqlite+aiosqlite://`` scheme.

SQLite has no concept of replicas; a config with a REPLICA node still works
(the base adapter simply routes reads to it), but in practice SQLite
deployments should configure a single MASTER node only.
"""

from __future__ import annotations

from typing import Any

from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncEngine

from krossdb.adapters.relational.base import SQLAlchemyAdapter
from krossdb.core.enums import DatabaseKind
from krossdb.factory.db_factory import register_adapter


class SQLiteAdapter(SQLAlchemyAdapter):
    kind = DatabaseKind.SQLITE

    def _configure_engine(self, engine: AsyncEngine) -> None:
        # The sqlite3 driver (and aiosqlite on top of it) only emits BEGIN
        # lazily before INSERT/UPDATE/DELETE, never before SAVEPOINT. So when
        # a Unit of Work's first statement is a SAVEPOINT (bulk_create /
        # bulk_update), there is no outer transaction, RELEASE SAVEPOINT
        # commits on the spot, and a later UoW rollback can't undo it.
        # SQLAlchemy's documented fix: turn off the driver's own transaction
        # handling and emit BEGIN ourselves whenever SQLAlchemy begins one.
        @event.listens_for(engine.sync_engine, "connect")
        def _disable_driver_transactions(dbapi_connection: Any, _record: Any) -> None:
            dbapi_connection.isolation_level = None

        @event.listens_for(engine.sync_engine, "begin")
        def _emit_begin(conn: Any) -> None:
            conn.exec_driver_sql("BEGIN")


register_adapter(DatabaseKind.SQLITE, SQLiteAdapter)

__all__ = ["SQLiteAdapter"]
