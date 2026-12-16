"""Generic repository over any SQLAlchemy Core ``Table``, backed by :class:`SQLAlchemyAdapter`.

Works identically against Postgres/MySQL/SQLite: callers hand it a Pydantic
model plus a plain :class:`sqlalchemy.Table` (no ORM mapping required), and
every query is built with SQLAlchemy Core's expression language, which
parameterizes all values automatically.

Gotcha for table authors: :class:`~krossdb.models.base.Entity` timestamps are
timezone-aware (``datetime.now(UTC)``). Declare datetime columns as
``DateTime(timezone=True)`` — a plain ``DateTime`` maps to Postgres'
``TIMESTAMP WITHOUT TIME ZONE`` and asyncpg rejects binding a tz-aware value
into it.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any, TypeVar, cast

from sqlalchemy import CursorResult, Table, delete, func, select, update
from sqlalchemy.engine import RowMapping
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql import Select
from sqlalchemy.sql.elements import ColumnElement

from krossdb.adapters.relational.base import SQLAlchemyAdapter
from krossdb.core.enums import RoutingRole
from krossdb.core.exception_mapper import translate_exceptions
from krossdb.core.exceptions import (
    KrossDBError,
    RecordNotFoundError,
    UnsupportedOperationError,
    ValidationError_,
)
from krossdb.interfaces.repository import (
    AbstractRepository,
    BulkResult,
    FieldFilter,
    IdempotencyGuard,
    Operator,
    Page,
    SortSpec,
    Specification,
    TId,
    TModel,
    _normalize_criteria,
    _validate_page_args,
)

_SelectT = TypeVar("_SelectT", bound="Select[Any]")


def _column(table: Table, field: str) -> ColumnElement[Any]:
    """Look up ``field`` on ``table``, failing with a library error instead of a bare ``KeyError``."""

    try:
        return cast("ColumnElement[Any]", table.c[field])
    except KeyError:
        raise ValidationError_(
            f"Unknown column {field!r} on table {table.name!r}",
            context={"table": table.name, "field": field},
        ) from None


def _condition_for_filter(table: Table, filt: FieldFilter) -> ColumnElement[bool]:
    column = _column(table, filt.field)
    operator = filt.operator
    value = filt.value
    # SQLAlchemy's comparison dunders are typed to return Any (they can't
    # narrow object.__eq__'s signature), so each needs an explicit cast.
    if operator is Operator.EQ:
        return cast("ColumnElement[bool]", column == value)
    if operator is Operator.NE:
        return cast("ColumnElement[bool]", column != value)
    if operator is Operator.GT:
        return cast("ColumnElement[bool]", column > value)
    if operator is Operator.GTE:
        return cast("ColumnElement[bool]", column >= value)
    if operator is Operator.LT:
        return cast("ColumnElement[bool]", column < value)
    if operator is Operator.LTE:
        return cast("ColumnElement[bool]", column <= value)
    if operator is Operator.IN:
        return column.in_(value)
    if operator is Operator.NOT_IN:
        return ~column.in_(value)
    if operator is Operator.CONTAINS:
        return column.contains(value, autoescape=True)
    if operator is Operator.IS_NULL:
        # `value` defaults to None (falsy) on FieldFilter, so treat only an
        # explicit False as "IS NOT NULL" — otherwise the operator's own name
        # would be contradicted by omitting `value` entirely.
        return column.is_not(None) if value is False else column.is_(None)
    raise UnsupportedOperationError(
        f"Operator {operator!r} is not supported by the relational adapter"
    )


def _apply_criteria(
    stmt: _SelectT, table: Table, criteria: Mapping[str, Any] | Specification | None
) -> _SelectT:
    for filt in _normalize_criteria(criteria):
        stmt = stmt.where(_condition_for_filter(table, filt))
    return stmt


_WhereableT = TypeVar("_WhereableT")


def _apply_extra_criteria(
    stmt: _WhereableT, table: Table, extra_criteria: Specification | None
) -> _WhereableT:
    """Like :func:`_apply_criteria` but for ``Update``/``Delete`` statements.

    Those don't share a base class with ``Select`` in SQLAlchemy's typing, so
    this takes a separate (structurally identical) type var; both just need
    a ``.where(...)`` method that returns the same statement type.
    """

    for filt in extra_criteria or []:
        stmt = stmt.where(_condition_for_filter(table, filt))  # type: ignore[attr-defined]
    return stmt


class SQLAlchemyRepository(AbstractRepository[TModel, TId]):
    """CRUD/bulk/query implementation shared by Postgres, MySQL, and SQLite.

    ``id_column`` names the primary-key column used by :meth:`get_by_id`,
    :meth:`update`, :meth:`delete`, and the bulk variants.

    ``idempotency`` enforces ``idempotency_key`` on :meth:`create` and
    :meth:`bulk_create`. With :class:`~krossdb.uow.idempotency.SQLAlchemyIdempotencyStore`
    the replay record commits in the same transaction as the insert, so keyed
    calls must run inside a :class:`~krossdb.uow.sqlalchemy_uow.SQLAlchemyUnitOfWork`.
    """

    def __init__(
        self,
        adapter: SQLAlchemyAdapter,
        table: Table,
        model: type[TModel],
        *,
        id_column: str = "id",
        idempotency: IdempotencyGuard | None = None,
    ) -> None:
        self.adapter = adapter
        self.table = table
        self.model = model
        self.id_column = id_column
        self.idempotency = idempotency

    def _row_to_model(self, row: RowMapping) -> TModel:
        return self.model.model_validate(dict(row))

    async def get_by_id(self, id_: TId) -> TModel | None:
        stmt = select(self.table).where(self.table.c[self.id_column] == id_)

        async def _read() -> RowMapping | None:
            async with self.adapter.acquire(role=RoutingRole.REPLICA) as session:
                with translate_exceptions(table=self.table.name, op="get_by_id"):
                    result = await session.execute(stmt)
                return result.mappings().first()

        row = await self.adapter.run_read(_read, operation_name=f"{self.table.name}.get_by_id")
        return self._row_to_model(row) if row is not None else None

    async def create(self, entity: TModel, *, idempotency_key: str | None = None) -> TModel:
        return await self._run_idempotent(
            idempotency_key,
            "create",
            self._entity_fingerprint(entity),
            lambda: self._create(entity),
            self.model,
        )

    async def _create(self, entity: TModel) -> TModel:
        # Python mode (not "json"): keeps UUID/datetime/etc. as native Python
        # objects so they bind correctly against native column types (e.g.
        # SQLAlchemy 2.0's `Uuid`/`DateTime`) instead of being pre-stringified.
        values = entity.model_dump(mode="python")
        stmt = self.table.insert().values(**values)
        async with self.adapter.acquire(role=RoutingRole.MASTER) as session:
            with translate_exceptions(table=self.table.name, op="create"):
                await session.execute(stmt)
        return entity

    async def _update_in_session(
        self,
        session: AsyncSession,
        id_: TId,
        changes: Mapping[str, Any],
        extra_criteria: Specification | None,
    ) -> TModel:
        if not changes:
            raise ValidationError_(
                "update() requires at least one field to change",
                context={"table": self.table.name},
            )
        for field in changes:
            _column(self.table, field)
        stmt = update(self.table).where(self.table.c[self.id_column] == id_).values(**dict(changes))
        stmt = _apply_extra_criteria(stmt, self.table, extra_criteria)
        with translate_exceptions(table=self.table.name, op="update"):
            result = cast("CursorResult[Any]", await session.execute(stmt))
        if result.rowcount == 0:
            # Indistinguishable from "id doesn't exist" by design: a row that
            # exists but fails extra_criteria (e.g. belongs to another tenant)
            # must not leak its existence through a different error branch.
            raise RecordNotFoundError(self.model.__name__, id_)
        # Read back on the same (master) session: replicas can lag behind a
        # successful write, and the row is visible here before commit.
        read_stmt = select(self.table).where(self.table.c[self.id_column] == id_)
        with translate_exceptions(table=self.table.name, op="update_readback"):
            row = (await session.execute(read_stmt)).mappings().first()
        if row is None:
            raise RecordNotFoundError(self.model.__name__, id_)
        return self._row_to_model(row)

    async def update(
        self,
        id_: TId,
        changes: Mapping[str, Any],
        *,
        extra_criteria: Specification | None = None,
    ) -> TModel:
        async with self.adapter.acquire(role=RoutingRole.MASTER) as session:
            return await self._update_in_session(session, id_, changes, extra_criteria)

    async def delete(self, id_: TId, *, extra_criteria: Specification | None = None) -> bool:
        stmt = delete(self.table).where(self.table.c[self.id_column] == id_)
        stmt = _apply_extra_criteria(stmt, self.table, extra_criteria)
        async with self.adapter.acquire(role=RoutingRole.MASTER) as session:
            with translate_exceptions(table=self.table.name, op="delete"):
                result = cast("CursorResult[Any]", await session.execute(stmt))
        return result.rowcount > 0

    async def find(
        self,
        criteria: Mapping[str, Any] | Specification | None = None,
        *,
        limit: int = 50,
        offset: int = 0,
        sort: Sequence[SortSpec] | None = None,
    ) -> Page[TModel]:
        _validate_page_args(limit, offset)
        stmt = _apply_criteria(select(self.table), self.table, criteria)
        sorted_fields: set[str] = set()
        for spec in sort or ():
            column = _column(self.table, spec.field)
            stmt = stmt.order_by(column.desc() if spec.descending else column.asc())
            sorted_fields.add(spec.field)
        if self.id_column not in sorted_fields:
            # LIMIT/OFFSET without a total order lets the database return rows
            # in any order, so consecutive pages could repeat or skip rows.
            # The primary key is a cheap, always-unique tie-breaker.
            stmt = stmt.order_by(self.table.c[self.id_column].asc())

        count_stmt = select(func.count()).select_from(stmt.subquery())
        page_stmt = stmt.limit(limit).offset(offset)

        async def _read() -> tuple[int, Sequence[RowMapping]]:
            async with self.adapter.acquire(role=RoutingRole.REPLICA) as session:
                with translate_exceptions(table=self.table.name, op="find"):
                    total = (await session.execute(count_stmt)).scalar_one()
                    result = await session.execute(page_stmt)
                return total, result.mappings().all()

        total, rows = await self.adapter.run_read(_read, operation_name=f"{self.table.name}.find")
        items = [self._row_to_model(row) for row in rows]
        return Page(items=items, total=total, limit=limit, offset=offset)

    async def count(self, criteria: Mapping[str, Any] | Specification | None = None) -> int:
        stmt = _apply_criteria(select(func.count()).select_from(self.table), self.table, criteria)

        async def _read() -> int:
            async with self.adapter.acquire(role=RoutingRole.REPLICA) as session:
                with translate_exceptions(table=self.table.name, op="count"):
                    return int((await session.execute(stmt)).scalar_one())

        return await self.adapter.run_read(_read, operation_name=f"{self.table.name}.count")

    async def bulk_create(
        self, entities: Sequence[TModel], *, idempotency_key: str | None = None
    ) -> BulkResult[TModel]:
        return await self._run_idempotent(
            idempotency_key,
            "bulk_create",
            [self._entity_fingerprint(entity) for entity in entities],
            lambda: self._bulk_create(entities),
            self._bulk_result_model(),
        )

    async def _bulk_create(self, entities: Sequence[TModel]) -> BulkResult[TModel]:
        succeeded: list[TModel] = []
        failed: dict[int, str] = {}
        async with self.adapter.acquire(role=RoutingRole.MASTER) as session:
            for index, entity in enumerate(entities):
                try:
                    # Each insert gets its own SAVEPOINT, so one failure only
                    # discards that item instead of the whole batch (and
                    # doesn't poison the outer transaction for the remaining
                    # items or for callers running this inside a UoW).
                    async with session.begin_nested():
                        with translate_exceptions(table=self.table.name, op="bulk_create"):
                            await session.execute(
                                self.table.insert().values(**entity.model_dump(mode="python"))
                            )
                    succeeded.append(entity)
                except KrossDBError as exc:
                    failed[index] = str(exc)
        return BulkResult(succeeded=succeeded, failed=failed)

    async def bulk_update(
        self,
        updates: Mapping[TId, Mapping[str, Any]],
        *,
        extra_criteria: Specification | None = None,
    ) -> BulkResult[TModel]:
        succeeded: list[TModel] = []
        failed: dict[int, str] = {}
        async with self.adapter.acquire(role=RoutingRole.MASTER) as session:
            for index, (id_, changes) in enumerate(updates.items()):
                try:
                    # Same SAVEPOINT-per-item strategy as bulk_create: on
                    # Postgres a failed statement aborts the whole enclosing
                    # transaction, so without it one bad item inside a Unit of
                    # Work would make every later item (and the UoW commit) fail.
                    async with session.begin_nested():
                        updated = await self._update_in_session(
                            session, id_, changes, extra_criteria
                        )
                    succeeded.append(updated)
                except KrossDBError as exc:
                    failed[index] = str(exc)
        return BulkResult(succeeded=succeeded, failed=failed)

    async def bulk_delete(
        self, ids: Sequence[TId], *, extra_criteria: Specification | None = None
    ) -> int:
        if not ids:
            return 0
        stmt = delete(self.table).where(self.table.c[self.id_column].in_(ids))
        stmt = _apply_extra_criteria(stmt, self.table, extra_criteria)
        async with self.adapter.acquire(role=RoutingRole.MASTER) as session:
            with translate_exceptions(table=self.table.name, op="bulk_delete"):
                result = cast("CursorResult[Any]", await session.execute(stmt))
        return result.rowcount


__all__ = ["SQLAlchemyRepository"]
