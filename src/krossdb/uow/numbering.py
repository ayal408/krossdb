"""Per-parent running numbers (line 1, 2, 3 ... of each order), safe under concurrency.

``MAX(number) + 1`` computed by two transactions at once gives both the same
number. :func:`allocate_next_number` takes a lock that lasts until the caller's
Unit of Work ends, so a second allocation for the *same* parent waits until the
first one has committed (or rolled back), then sees its row. Allocations for
different parents never wait for each other on PostgreSQL.

- **PostgreSQL:** a transaction-level advisory lock keyed on the table, column
  and parent values (``pg_advisory_xact_lock``), released at commit/rollback.
- **SQLite:** the database write lock, taken before the read (SQLite has one
  writer at a time, so every allocation is serialized). Call it *before* any
  other read in the Unit of Work: a SQLite transaction that already holds a
  read lock can't wait for the write lock and fails with "database is locked"
  instead.
- Other backends raise :class:`UnsupportedOperationError`.

Numbers come from ``MAX + 1``, so a deleted row in the middle never has its
number reused; deleting the *highest* row frees that number again. A unique
constraint on ``(parent columns..., number column)`` is still recommended as a
backstop.

Usage::

    async with SQLAlchemyUnitOfWork(adapter) as uow:
        line_no = await allocate_next_number(
            adapter, order_lines, "line_no", scope={"order_id": order.id}
        )
        await lines.create(OrderLine(order_id=order.id, line_no=line_no, ...))
        await uow.commit()
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from sqlalchemy import Integer, String, Table, cast, func, select, text, update
from sqlalchemy.sql.elements import ColumnElement

from krossdb.adapters.relational.base import SQLAlchemyAdapter
from krossdb.core.enums import RoutingRole
from krossdb.core.exception_mapper import translate_exceptions
from krossdb.core.exceptions import (
    NoActiveTransactionError,
    UnsupportedOperationError,
    ValidationError_,
)


def _canonical(value: Any) -> Any:
    """One spelling per value, so equal numbers (1, 1.0, Decimal("1.00")) share a lock."""

    if isinstance(value, bool) or value is None:
        return value
    if isinstance(value, (int, float, Decimal)):
        return ["n", format(Decimal(str(value)).normalize(), "f")]
    return value


def _lock_key(table: str, column: str, scope: Mapping[str, Any]) -> int:
    """A stable signed 64-bit key for pg_advisory_xact_lock (same in every process)."""

    items = sorted((name, _canonical(value)) for name, value in scope.items())
    raw = json.dumps([table, column, items], default=str, separators=(",", ":"))
    return int.from_bytes(hashlib.sha256(raw.encode("utf-8")).digest()[:8], "big", signed=True)


async def allocate_next_number(
    adapter: SQLAlchemyAdapter,
    table: Table,
    column: str,
    *,
    scope: Mapping[str, Any],
    start: int = 1,
) -> int:
    """Return the next number for ``column`` among the rows of ``table`` matching ``scope``.

    ``scope`` maps parent column names to values, e.g. ``{"order_id": order.id}``.
    Must run inside a :class:`~krossdb.uow.sqlalchemy_uow.SQLAlchemyUnitOfWork`
    so the lock lasts until the row using the number is committed. ``start`` is
    the number given to the first row of a parent.
    """

    if not adapter.in_unit_of_work:
        raise NoActiveTransactionError(
            "allocate_next_number() must be called inside a Unit of Work, so its lock "
            "lasts until the row that uses the number is committed"
        )
    if not scope:
        raise ValidationError_("scope must name at least one parent column")
    for name in (column, *scope):
        if name not in table.c:
            raise ValidationError_(
                f"Unknown column {name!r} on table {table.name!r}",
                context={"table": table.name, "field": name},
            )

    number_column: ColumnElement[Any] = table.c[column]
    if isinstance(table.c[column].type, String):
        # Numbers kept in a text column (as some schemas do) must compare as integers.
        number_column = cast(table.c[column], Integer)
    conditions = [table.c[name] == value for name, value in scope.items()]

    async with adapter.acquire(role=RoutingRole.MASTER) as session:
        dialect = session.get_bind().dialect.name
        with translate_exceptions(table=table.name, op="allocate_next_number"):
            if dialect == "postgresql":
                await session.execute(
                    text("SELECT pg_advisory_xact_lock(:key)"),
                    {"key": _lock_key(table.name, column, scope)},
                )
            elif dialect == "sqlite":
                # A write that matches no rows still takes SQLite's write lock,
                # so the MAX() below can't race another writer's insert.
                await session.execute(
                    update(table).where(text("0 = 1")).values({column: table.c[column]})
                )
            else:
                raise UnsupportedOperationError(
                    f"allocate_next_number() supports PostgreSQL and SQLite, not {dialect}"
                )
            current = (
                await session.execute(select(func.max(number_column)).where(*conditions))
            ).scalar_one()
    return start if current is None else int(current) + 1


__all__ = ["allocate_next_number"]
