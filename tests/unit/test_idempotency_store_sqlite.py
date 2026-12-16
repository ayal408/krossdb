"""SQLAlchemyIdempotencyStore against real SQLite, inside real Units of Work."""

from __future__ import annotations

from collections.abc import AsyncIterator

import pytest
import pytest_asyncio
from sqlalchemy import Column, DateTime, Integer, MetaData, String, Table, Uuid, func, select

from krossdb.adapters.relational.sqlite import SQLiteAdapter
from krossdb.core.config import ConnectionConfig, NodeConfig
from krossdb.core.enums import DatabaseKind, RoutingRole
from krossdb.core.exceptions import IdempotencyConflictError, NoActiveTransactionError
from krossdb.models.base import Entity
from krossdb.repositories.relational_repository import SQLAlchemyRepository
from krossdb.uow.idempotency import SQLAlchemyIdempotencyStore
from krossdb.uow.sqlalchemy_uow import SQLAlchemyUnitOfWork

pytestmark = pytest.mark.unit


class Order(Entity):
    item: str
    quantity: int


@pytest_asyncio.fixture
async def setup(tmp_path) -> AsyncIterator[tuple[SQLiteAdapter, SQLAlchemyRepository, SQLAlchemyIdempotencyStore]]:
    metadata = MetaData()
    orders = Table(
        "orders",
        metadata,
        Column("id", Uuid, primary_key=True),
        Column("tenant_id", String, nullable=True),
        Column("created_at", DateTime(timezone=True)),
        Column("updated_at", DateTime(timezone=True)),
        Column("version", Integer),
        Column("item", String),
        Column("quantity", Integer),
    )
    adapter = SQLiteAdapter(
        ConnectionConfig(
            name="idem",
            kind=DatabaseKind.SQLITE,
            nodes=[NodeConfig(dsn=f"sqlite+aiosqlite:///{tmp_path / 'idem.db'}", role=RoutingRole.MASTER)],
        )
    )
    await adapter.connect()
    store = SQLAlchemyIdempotencyStore(adapter, metadata=metadata)
    async with adapter.acquire() as session:
        await session.run_sync(lambda s: metadata.create_all(s.connection()))
    yield adapter, SQLAlchemyRepository(adapter, orders, Order), store
    await adapter.disconnect()


async def _count(adapter: SQLiteAdapter, table: Table) -> int:
    async with adapter.acquire() as session:
        return int((await session.execute(select(func.count()).select_from(table))).scalar_one())


async def test_replay_returns_stored_result_without_running_again(setup) -> None:
    adapter, repo, store = setup
    calls = 0

    async def place() -> Order:
        nonlocal calls
        calls += 1
        return await repo.create(Order(item="apple", quantity=2))

    payload = {"item": "apple", "quantity": 2}
    async with SQLAlchemyUnitOfWork(adapter) as uow:
        first = await store.run("k1", payload, place, Order)
        await uow.commit()
    async with SQLAlchemyUnitOfWork(adapter) as uow:
        second = await store.run("k1", payload, place, Order)
        await uow.commit()

    assert calls == 1
    assert second == first
    assert await _count(adapter, repo.table) == 1


async def test_same_key_with_different_payload_conflicts(setup) -> None:
    adapter, repo, store = setup

    async def place() -> Order:
        return await repo.create(Order(item="apple", quantity=2))

    async with SQLAlchemyUnitOfWork(adapter) as uow:
        await store.run("k1", {"quantity": 2}, place, Order)
        await uow.commit()
    with pytest.raises(IdempotencyConflictError):
        async with SQLAlchemyUnitOfWork(adapter):
            await store.run("k1", {"quantity": 3}, place, Order)


async def test_scopes_keep_key_spaces_apart(setup) -> None:
    adapter, repo, store = setup

    async def place() -> Order:
        return await repo.create(Order(item="apple", quantity=1))

    async with SQLAlchemyUnitOfWork(adapter) as uow:
        a = await store.run("k1", {}, place, Order, scope="user-a")
        b = await store.run("k1", {}, place, Order, scope="user-b")
        await uow.commit()

    assert a.id != b.id
    assert await _count(adapter, repo.table) == 2


async def test_rollback_discards_record_and_writes_together(setup) -> None:
    adapter, repo, store = setup
    calls = 0

    async def place() -> Order:
        nonlocal calls
        calls += 1
        return await repo.create(Order(item="apple", quantity=1))

    with pytest.raises(RuntimeError):
        async with SQLAlchemyUnitOfWork(adapter):
            await store.run("k1", {}, place, Order)
            raise RuntimeError("payment declined after the write")

    assert await _count(adapter, repo.table) == 0
    assert await _count(adapter, store.table) == 0

    # The key is free again, so a retry runs the operation for real.
    async with SQLAlchemyUnitOfWork(adapter) as uow:
        await store.run("k1", {}, place, Order)
        await uow.commit()
    assert calls == 2
    assert await _count(adapter, repo.table) == 1


async def test_failing_operation_leaves_no_record(setup) -> None:
    adapter, _, store = setup

    async def boom() -> Order:
        raise ValueError("invalid order")

    with pytest.raises(ValueError):
        async with SQLAlchemyUnitOfWork(adapter):
            await store.run("k1", {}, boom, Order)

    assert await _count(adapter, store.table) == 0


async def test_reentrant_call_with_same_key_is_rejected(setup) -> None:
    adapter, repo, store = setup

    async def outer() -> Order:
        return await store.run("k1", {}, inner, Order)

    async def inner() -> Order:
        return await repo.create(Order(item="apple", quantity=1))

    with pytest.raises(IdempotencyConflictError, match="already being processed"):
        async with SQLAlchemyUnitOfWork(adapter):
            await store.run("k1", {}, outer, Order)


async def test_requires_a_unit_of_work(setup) -> None:
    _, repo, store = setup

    async def place() -> Order:
        return await repo.create(Order(item="apple", quantity=1))

    with pytest.raises(NoActiveTransactionError):
        await store.run("k1", {}, place, Order)
    with pytest.raises(ValueError):
        await store.run("", {}, place, Order)


async def test_default_table_definition(setup) -> None:
    _, _, store = setup
    assert store.table.name == "krossdb_idempotency"
    assert [c.name for c in store.table.primary_key.columns] == ["scope", "idempotency_key"]
    assert isinstance(store.table.c.idempotency_key.type, String)


async def test_concurrent_duplicates_run_once_on_sqlite(setup) -> None:
    import asyncio

    adapter, repo, store = setup
    calls = 0

    async def place() -> Order:
        nonlocal calls
        calls += 1
        order = await repo.create(Order(item="apple", quantity=1))
        await asyncio.sleep(0.2)  # hold the write lock while the twin request waits
        return order

    async def request() -> Order:
        async with SQLAlchemyUnitOfWork(adapter) as uow:
            result = await store.run("same", {"item": "apple"}, place, Order)
            await uow.commit()
            return result

    first, second = await asyncio.gather(request(), request())

    assert calls == 1
    assert first == second
    assert await _count(adapter, repo.table) == 1


async def test_same_key_in_two_tenants_runs_twice(setup) -> None:
    from krossdb.core.context import tenant_scope

    adapter, repo, store = setup

    async def place(item: str) -> Order:
        return await repo.create(Order(item=item, quantity=1))

    payload = {"item": "apple", "quantity": 1}
    with tenant_scope("a"):
        async with SQLAlchemyUnitOfWork(adapter) as uow:
            first = await store.run("k", payload, lambda: place("a"), Order)
            await uow.commit()
    with tenant_scope("b"):
        async with SQLAlchemyUnitOfWork(adapter) as uow:
            second = await store.run("k", payload, lambda: place("b"), Order)
            await uow.commit()

    assert first.id != second.id
    assert (first.item, second.item) == ("a", "b")
