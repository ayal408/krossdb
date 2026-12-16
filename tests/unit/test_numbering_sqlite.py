"""allocate_next_number() against real SQLite inside real Units of Work."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator

import pytest
import pytest_asyncio
from sqlalchemy import Column, Integer, MetaData, String, Table, insert, select

from krossdb.adapters.relational.sqlite import SQLiteAdapter
from krossdb.core.config import ConnectionConfig, NodeConfig
from krossdb.core.enums import DatabaseKind, RoutingRole
from krossdb.core.exceptions import NoActiveTransactionError, ValidationError_
from krossdb.uow.numbering import allocate_next_number
from krossdb.uow.sqlalchemy_uow import SQLAlchemyUnitOfWork

pytestmark = pytest.mark.unit

metadata = MetaData()
lines = Table(
    "order_lines",
    metadata,
    Column("id", Integer, primary_key=True),
    Column("order_id", String(36), nullable=False),
    Column("line_no", Integer, nullable=False),
)
text_numbers = Table(
    "text_numbers",
    metadata,
    Column("id", Integer, primary_key=True),
    Column("parent", String(36), nullable=False),
    Column("number", String(10), nullable=False),
)


@pytest_asyncio.fixture
async def adapter(tmp_path) -> AsyncIterator[SQLiteAdapter]:
    adapter = SQLiteAdapter(ConnectionConfig(
        name="numbering", kind=DatabaseKind.SQLITE,
        nodes=[NodeConfig(dsn=f"sqlite+aiosqlite:///{tmp_path / 'n.db'}", role=RoutingRole.MASTER)],
    ))
    await adapter.connect()
    async with adapter.acquire() as session:
        await session.run_sync(lambda s: metadata.create_all(s.connection()))
    yield adapter
    await adapter.disconnect()


async def _add_line(adapter: SQLiteAdapter, order_id: str, *, hold: float = 0.0) -> int:
    async with SQLAlchemyUnitOfWork(adapter) as uow:
        number = await allocate_next_number(adapter, lines, "line_no", scope={"order_id": order_id})
        async with adapter.acquire() as session:
            await session.execute(insert(lines).values(order_id=order_id, line_no=number))
        await asyncio.sleep(hold)
        await uow.commit()
    return number


async def _numbers(adapter: SQLiteAdapter, order_id: str) -> list[int]:
    async with adapter.acquire() as session:
        rows = await session.execute(
            select(lines.c.line_no).where(lines.c.order_id == order_id).order_by(lines.c.line_no)
        )
        return [r[0] for r in rows]


async def test_numbers_run_per_parent(adapter) -> None:
    assert [await _add_line(adapter, "A") for _ in range(3)] == [1, 2, 3]
    assert await _add_line(adapter, "B") == 1
    assert await _add_line(adapter, "A") == 4


async def test_concurrent_allocations_never_repeat_a_number(adapter) -> None:
    results = await asyncio.gather(*(_add_line(adapter, "A", hold=0.05) for _ in range(5)))

    assert sorted(results) == [1, 2, 3, 4, 5]
    assert await _numbers(adapter, "A") == [1, 2, 3, 4, 5]


async def test_rolled_back_allocation_frees_the_number(adapter) -> None:
    await _add_line(adapter, "A")
    with pytest.raises(RuntimeError):
        async with SQLAlchemyUnitOfWork(adapter):
            await allocate_next_number(adapter, lines, "line_no", scope={"order_id": "A"})
            raise RuntimeError("order rejected")
    assert await _add_line(adapter, "A") == 2


async def test_text_column_numbers_compare_as_integers(adapter) -> None:
    async with SQLAlchemyUnitOfWork(adapter) as uow:
        async with adapter.acquire() as session:
            await session.execute(insert(text_numbers).values(parent="p", number="9"))
            await session.execute(insert(text_numbers).values(parent="p", number="10"))
        assert await allocate_next_number(adapter, text_numbers, "number", scope={"parent": "p"}) == 11
        assert await allocate_next_number(
            adapter, text_numbers, "number", scope={"parent": "q"}, start=100
        ) == 100
        await uow.commit()


async def test_requires_a_unit_of_work_and_valid_columns(adapter) -> None:
    with pytest.raises(NoActiveTransactionError):
        await allocate_next_number(adapter, lines, "line_no", scope={"order_id": "A"})
    async with SQLAlchemyUnitOfWork(adapter):
        with pytest.raises(ValidationError_):
            await allocate_next_number(adapter, lines, "nope", scope={"order_id": "A"})
        with pytest.raises(ValidationError_):
            await allocate_next_number(adapter, lines, "line_no", scope={})


def test_lock_key_is_the_same_for_equal_numeric_scopes() -> None:
    from decimal import Decimal

    from krossdb.uow.numbering import _lock_key

    keys = {
        _lock_key("lines", "no", {"order_id": v})
        for v in (1, 1.0, Decimal("1.0"), Decimal("1.00"))
    }
    assert len(keys) == 1
    assert _lock_key("lines", "no", {"order_id": 1}) != _lock_key("lines", "no", {"order_id": 2})
    assert _lock_key("lines", "no", {"order_id": True}) != _lock_key("lines", "no", {"order_id": 1})
