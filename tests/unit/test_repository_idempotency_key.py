"""``idempotency_key`` on repository ``create``/``bulk_create`` (issue #68).

Runs against real SQLite with both guards: the cache-backed
:class:`IdempotencyManager` and the table-backed :class:`SQLAlchemyIdempotencyStore`.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any

import pytest
import pytest_asyncio
from sqlalchemy import Column, DateTime, Integer, MetaData, String, Table, Uuid, func, select

from krossdb.adapters.relational.sqlite import SQLiteAdapter
from krossdb.core.config import ConnectionConfig, NodeConfig
from krossdb.core.context import tenant_scope
from krossdb.core.enums import DatabaseKind, RoutingRole
from krossdb.core.exceptions import IdempotencyConflictError, UnsupportedOperationError
from krossdb.core.idempotency import IdempotencyManager
from krossdb.interfaces.repository import IdempotencyGuard
from krossdb.models.base import Entity
from krossdb.multitenancy.context import TenantScopedRepository
from krossdb.repositories.relational_repository import SQLAlchemyRepository
from krossdb.uow.idempotency import SQLAlchemyIdempotencyStore, idempotency_table
from krossdb.uow.sqlalchemy_uow import SQLAlchemyUnitOfWork

from .test_idempotency import FakeCache

pytestmark = pytest.mark.unit


class Order(Entity):
    item: str
    quantity: int


_metadata = MetaData()
_orders = Table(
    "orders",
    _metadata,
    Column("id", Uuid, primary_key=True),
    Column("tenant_id", String, nullable=True),
    Column("created_at", DateTime(timezone=True)),
    Column("updated_at", DateTime(timezone=True)),
    Column("version", Integer),
    Column("item", String),
    Column("quantity", Integer),
)
_idem_table = idempotency_table(_metadata)


@pytest_asyncio.fixture
async def adapter(tmp_path: Any) -> AsyncIterator[SQLiteAdapter]:
    adapter = SQLiteAdapter(
        ConnectionConfig(
            name="idem-repo",
            kind=DatabaseKind.SQLITE,
            nodes=[
                NodeConfig(
                    dsn=f"sqlite+aiosqlite:///{tmp_path / 'idem.db'}", role=RoutingRole.MASTER
                )
            ],
        )
    )
    await adapter.connect()
    async with adapter.acquire() as session:
        await session.run_sync(lambda s: _metadata.create_all(s.connection()))
    yield adapter
    await adapter.disconnect()


async def _count(adapter: SQLiteAdapter) -> int:
    async with adapter.acquire() as session:
        return int((await session.execute(select(func.count()).select_from(_orders))).scalar_one())


def _cache_repo(adapter: SQLiteAdapter) -> SQLAlchemyRepository[Order, Any]:
    return SQLAlchemyRepository(adapter, _orders, Order, idempotency=IdempotencyManager(FakeCache()))  # type: ignore[arg-type]


async def test_create_replay_returns_first_entity_without_second_insert(
    adapter: SQLiteAdapter,
) -> None:
    repo = _cache_repo(adapter)
    first = await repo.create(Order(item="book", quantity=1), idempotency_key="k1")
    # A client retry builds a fresh object: new auto id and timestamps.
    again = await repo.create(Order(item="book", quantity=1), idempotency_key="k1")
    assert again.id == first.id
    assert await _count(adapter) == 1


async def test_create_replay_with_different_payload_raises(adapter: SQLiteAdapter) -> None:
    repo = _cache_repo(adapter)
    await repo.create(Order(item="book", quantity=1), idempotency_key="k1")
    with pytest.raises(IdempotencyConflictError):
        await repo.create(Order(item="book", quantity=2), idempotency_key="k1")
    assert await _count(adapter) == 1


async def test_same_key_for_create_and_bulk_create_is_a_conflict(adapter: SQLiteAdapter) -> None:
    repo = _cache_repo(adapter)
    await repo.create(Order(item="book", quantity=1), idempotency_key="k1")
    with pytest.raises(IdempotencyConflictError):
        await repo.bulk_create([Order(item="book", quantity=1)], idempotency_key="k1")


async def test_no_key_keeps_plain_inserts(adapter: SQLiteAdapter) -> None:
    repo = _cache_repo(adapter)
    await repo.create(Order(item="book", quantity=1))
    await repo.create(Order(item="book", quantity=1))
    assert await _count(adapter) == 2


async def test_key_without_guard_is_rejected_not_ignored(adapter: SQLiteAdapter) -> None:
    repo: SQLAlchemyRepository[Order, Any] = SQLAlchemyRepository(adapter, _orders, Order)
    with pytest.raises(UnsupportedOperationError, match="idempotency"):
        await repo.create(Order(item="book", quantity=1), idempotency_key="k1")
    with pytest.raises(UnsupportedOperationError, match="idempotency"):
        await repo.bulk_create([Order(item="book", quantity=1)], idempotency_key="k1")
    assert await _count(adapter) == 0


async def test_bulk_create_replay_returns_first_result(adapter: SQLiteAdapter) -> None:
    repo = _cache_repo(adapter)
    batch = [Order(item="a", quantity=1), Order(item="b", quantity=2)]
    first = await repo.bulk_create(batch, idempotency_key="bulk")
    again = await repo.bulk_create(
        [Order(item="a", quantity=1), Order(item="b", quantity=2)], idempotency_key="bulk"
    )
    assert [o.id for o in again.succeeded] == [o.id for o in first.succeeded]
    assert isinstance(again.succeeded[0], Order)
    assert await _count(adapter) == 2


async def test_database_store_commits_record_with_the_insert(adapter: SQLiteAdapter) -> None:
    store = SQLAlchemyIdempotencyStore(adapter, table=_idem_table)
    guard: IdempotencyGuard = store  # the store satisfies the repository protocol
    repo: SQLAlchemyRepository[Order, Any] = SQLAlchemyRepository(
        adapter, _orders, Order, idempotency=guard
    )

    async with SQLAlchemyUnitOfWork(adapter) as uow:
        first = await repo.create(Order(item="pen", quantity=3), idempotency_key="db-key")
        await uow.commit()
    async with SQLAlchemyUnitOfWork(adapter) as uow:
        again = await repo.create(Order(item="pen", quantity=3), idempotency_key="db-key")
        await uow.commit()

    assert again.id == first.id
    assert await _count(adapter) == 1


async def test_database_store_rolls_back_record_with_the_insert(adapter: SQLiteAdapter) -> None:
    repo: SQLAlchemyRepository[Order, Any] = SQLAlchemyRepository(
        adapter, _orders, Order, idempotency=SQLAlchemyIdempotencyStore(adapter, table=_idem_table)
    )
    async with SQLAlchemyUnitOfWork(adapter) as uow:
        await repo.create(Order(item="pen", quantity=3), idempotency_key="db-key")
        await uow.rollback()
    # The key was released with the rollback, so the retry really inserts.
    async with SQLAlchemyUnitOfWork(adapter) as uow:
        await repo.create(Order(item="pen", quantity=3), idempotency_key="db-key")
        await uow.commit()
    assert await _count(adapter) == 1


async def test_tenant_scoped_repository_passes_the_key_through(adapter: SQLiteAdapter) -> None:
    scoped = TenantScopedRepository(_cache_repo(adapter))
    with tenant_scope("t1"):
        first = await scoped.create(Order(item="book", quantity=1), idempotency_key="k1")
        again = await scoped.create(Order(item="book", quantity=1), idempotency_key="k1")
    assert again.id == first.id
    assert await _count(adapter) == 1
