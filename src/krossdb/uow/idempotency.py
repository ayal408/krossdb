"""Exactly-once idempotency stored in the database, inside the caller's Unit of Work.

:class:`~krossdb.core.idempotency.IdempotencyManager` keeps replay records in a
cache, which is written *after* the business transaction commits: a crash or
cache failure between the two lets a retry run the operation a second time.
:class:`SQLAlchemyIdempotencyStore` closes that gap the way a hand-written
service usually does: the replay record is a row in the same database, written
in the same transaction as the business changes, so both commit or neither does.

Concurrency: the record's primary key is ``(scope, idempotency_key)``. The
store inserts a claim row *before* running the operation (and before any read
of the table). A concurrent request
with the same key blocks on that insert (PostgreSQL/MySQL row lock, SQLite
database lock) until the first transaction ends: if it committed, the second
one sees the stored response; if it rolled back, the second one runs the
operation itself. Different keys never wait for each other.

Usage::

    store = SQLAlchemyIdempotencyStore(adapter, metadata=metadata)  # adds the table
    async with SQLAlchemyUnitOfWork(adapter) as uow:
        order = await store.run(key, request.model_dump(), lambda: orders.create(order), Order)
        await uow.commit()
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Awaitable, Callable
from typing import Any, TypeVar

from pydantic import BaseModel
from sqlalchemy import JSON, Column, DateTime, MetaData, String, Table, func, select, update

from krossdb.adapters.relational.base import SQLAlchemyAdapter
from krossdb.core.context import get_tenant_id
from krossdb.core.enums import RoutingRole
from krossdb.core.exception_mapper import translate_exceptions
from krossdb.core.exceptions import (
    DuplicateRecordError,
    IdempotencyConflictError,
    NoActiveTransactionError,
)

T = TypeVar("T", bound=BaseModel)

DEFAULT_TABLE_NAME = "krossdb_idempotency"
_SCOPE_LENGTH = 100


def idempotency_table(metadata: MetaData, name: str = DEFAULT_TABLE_NAME) -> Table:
    """Define the replay-record table on ``metadata`` (create it with your schema/migrations)."""

    return Table(
        name,
        metadata,
        Column("scope", String(_SCOPE_LENGTH), primary_key=True),
        Column("idempotency_key", String(255), primary_key=True),
        Column("fingerprint", String(64), nullable=False),
        # NULL while the claiming transaction is still running the operation.
        Column("response", JSON, nullable=True),
        Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    )


def _fingerprint(payload: Any) -> str:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _tenant_scope(scope: str) -> str:
    """``scope`` kept per tenant when a tenant context is active.

    Keys are chosen by clients, so two tenants can send the same one; without
    this, tenant B replaying tenant A's key (and payload) would get A's stored
    response. Long values are hashed to fit the ``scope`` column.
    """

    tenant = get_tenant_id()
    if tenant is None:
        return scope
    scoped = f"t:{len(tenant)}:{tenant}:{scope}"
    if len(scoped) <= _SCOPE_LENGTH:
        return scoped
    return "t#" + hashlib.sha256(scoped.encode("utf-8")).hexdigest()


class SQLAlchemyIdempotencyStore:
    """Runs an operation at most once per ``(scope, key)``, atomically with its writes."""

    def __init__(
        self,
        adapter: SQLAlchemyAdapter,
        *,
        table: Table | None = None,
        metadata: MetaData | None = None,
    ) -> None:
        if table is None:
            table = idempotency_table(metadata if metadata is not None else MetaData())
        self.adapter = adapter
        self.table = table

    async def run(
        self,
        idempotency_key: str,
        request_payload: Any,
        operation: Callable[[], Awaitable[T]],
        model: type[T],
        *,
        scope: str = "default",
    ) -> T:
        """Return the stored result for a replayed key, or run ``operation`` and store its result.

        Must be called inside a :class:`~krossdb.uow.sqlalchemy_uow.SQLAlchemyUnitOfWork`:
        the record is only durable once that Unit of Work commits, together with
        whatever ``operation`` wrote. Raises :class:`IdempotencyConflictError` when
        the key was already used with a different ``request_payload``.
        ``scope`` separates key spaces (e.g. per user or per operation name); under
        an active tenant context it is also kept per tenant automatically.
        """

        if not idempotency_key:
            raise ValueError("idempotency_key must not be empty")
        if not self.adapter.in_unit_of_work:
            raise NoActiveTransactionError(
                "SQLAlchemyIdempotencyStore.run() must be called inside a Unit of Work, "
                "so the replay record commits together with the operation's writes"
            )
        fingerprint = _fingerprint(request_payload)
        scope = _tenant_scope(scope)
        key_filter = (self.table.c.scope == scope) & (
            self.table.c.idempotency_key == idempotency_key
        )

        async with self.adapter.acquire(role=RoutingRole.MASTER) as session:
            # Claim first, read only on conflict. Reading first would open a
            # read snapshot (MySQL REPEATABLE READ) or a SQLite read lock that
            # the later INSERT can't upgrade, turning a wait into an error.
            try:
                # SAVEPOINT so a lost race doesn't abort the caller's transaction
                # (PostgreSQL aborts the whole transaction on a failed INSERT).
                async with session.begin_nested():
                    with translate_exceptions(table=self.table.name, op="idempotency_claim"):
                        await session.execute(
                            self.table.insert().values(
                                scope=scope,
                                idempotency_key=idempotency_key,
                                fingerprint=fingerprint,
                                response=None,
                            )
                        )
            except DuplicateRecordError:
                # The key exists: committed by another request (the INSERT waited
                # for it), or claimed earlier in this same transaction.
                stored = await self._replay(session, key_filter, idempotency_key, fingerprint, model)
                if stored is not None:
                    return stored
                raise

        result = await operation()

        async with self.adapter.acquire(role=RoutingRole.MASTER) as session:
            with translate_exceptions(table=self.table.name, op="idempotency_store"):
                await session.execute(
                    update(self.table)
                    .where(key_filter)
                    .values(response=result.model_dump(mode="json"))
                )
        return result

    async def _replay(
        self,
        session: Any,
        key_filter: Any,
        idempotency_key: str,
        fingerprint: str,
        model: type[T],
    ) -> T | None:
        with translate_exceptions(table=self.table.name, op="idempotency_lookup"):
            row = (
                await session.execute(
                    select(self.table.c.fingerprint, self.table.c.response)
                    .where(key_filter)
                    # A locking read sees the latest committed row even under
                    # MySQL's REPEATABLE READ snapshot (SQLite ignores it).
                    .with_for_update(read=True)
                )
            ).first()
        if row is None:
            return None
        if row.fingerprint != fingerprint:
            raise IdempotencyConflictError(
                f"Idempotency key {idempotency_key!r} was replayed with a different payload",
                context={"idempotency_key": idempotency_key},
            )
        if row.response is None:
            # Only visible to the claiming transaction itself (a re-entrant call
            # with the same key before the first one returned).
            raise IdempotencyConflictError(
                f"Idempotency key {idempotency_key!r} is already being processed",
                context={"idempotency_key": idempotency_key},
            )
        return model.model_validate(row.response)


__all__ = ["DEFAULT_TABLE_NAME", "SQLAlchemyIdempotencyStore", "idempotency_table"]
