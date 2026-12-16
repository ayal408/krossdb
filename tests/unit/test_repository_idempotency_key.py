"""``idempotency_key`` on repository ``create``/``bulk_create`` (issue #68).

Runs against real SQLite with both guards: the cache-backed
:class:`IdempotencyManager` and the table-backed :class:`SQLAlchemyIdempotencyStore`.
Reuses the ``setup`` fixture (orders table + idempotency table) of the store tests.
"""

from __future__ import annotations

from typing import Any

import pytest
from sqlalchemy import MetaData

from krossdb.adapters.relational.sqlite import SQLiteAdapter
from krossdb.core.context import tenant_scope
from krossdb.core.exceptions import IdempotencyConflictError, UnsupportedOperationError
from krossdb.core.idempotency import IdempotencyManager
from krossdb.interfaces.repository import IdempotencyGuard
from krossdb.multitenancy.context import TenantScopedRepository
from krossdb.repositories.relational_repository import SQLAlchemyRepository
from krossdb.uow.idempotency import SQLAlchemyIdempotencyStore
from krossdb.uow.sqlalchemy_uow import SQLAlchemyUnitOfWork

from .test_idempotency import FakeCache
from .test_idempotency_store_sqlite import Order, _count, setup  # noqa: F401  (fixture)

pytestmark = pytest.mark.unit

Repo = SQLAlchemyRepository[Order, Any]
Setup = tuple[SQLiteAdapter, Repo, SQLAlchemyIdempotencyStore]


@pytest.fixture
def env(setup: Setup) -> Setup:  # noqa: F811
    return setup


def _repo(env: Setup, guard: IdempotencyGuard | None) -> Repo:
    adapter, plain, _ = env
    return SQLAlchemyRepository(adapter, plain.table, Order, idempotency=guard)


def _cache_repo(env: Setup) -> Repo:
    return _repo(env, IdempotencyManager(FakeCache()))  # type: ignore[arg-type]


async def _rows(env: Setup) -> int:
    return await _count(env[0], env[1].table)


async def test_create_replay_returns_first_entity_without_second_insert(env: Setup) -> None:
    repo = _cache_repo(env)
    first = await repo.create(Order(item="book", quantity=1), idempotency_key="k1")
    # A client retry builds a fresh object: new auto id and timestamps.
    again = await repo.create(Order(item="book", quantity=1), idempotency_key="k1")
    assert again.id == first.id
    assert await _rows(env) == 1


async def test_create_replay_with_different_payload_raises(env: Setup) -> None:
    repo = _cache_repo(env)
    await repo.create(Order(item="book", quantity=1), idempotency_key="k1")
    with pytest.raises(IdempotencyConflictError):
        await repo.create(Order(item="book", quantity=2), idempotency_key="k1")
    assert await _rows(env) == 1


async def test_same_key_for_create_and_bulk_create_is_a_conflict(env: Setup) -> None:
    repo = _cache_repo(env)
    await repo.create(Order(item="book", quantity=1), idempotency_key="k1")
    with pytest.raises(IdempotencyConflictError):
        await repo.bulk_create([Order(item="book", quantity=1)], idempotency_key="k1")


async def test_no_key_keeps_plain_inserts(env: Setup) -> None:
    repo = _cache_repo(env)
    await repo.create(Order(item="book", quantity=1))
    await repo.create(Order(item="book", quantity=1))
    assert await _rows(env) == 2


async def test_key_without_guard_is_rejected_not_ignored(env: Setup) -> None:
    repo = _repo(env, None)
    with pytest.raises(UnsupportedOperationError, match="idempotency"):
        await repo.create(Order(item="book", quantity=1), idempotency_key="k1")
    with pytest.raises(UnsupportedOperationError, match="idempotency"):
        await repo.bulk_create([Order(item="book", quantity=1)], idempotency_key="k1")
    assert await _rows(env) == 0


async def test_bulk_create_replay_returns_first_result(env: Setup) -> None:
    repo = _cache_repo(env)
    first = await repo.bulk_create(
        [Order(item="a", quantity=1), Order(item="b", quantity=2)], idempotency_key="bulk"
    )
    again = await repo.bulk_create(
        [Order(item="a", quantity=1), Order(item="b", quantity=2)], idempotency_key="bulk"
    )
    assert [o.id for o in again.succeeded] == [o.id for o in first.succeeded]
    assert isinstance(again.succeeded[0], Order)
    assert await _rows(env) == 2


async def test_database_store_commits_record_with_the_insert(env: Setup) -> None:
    adapter, _, store = env
    repo = _repo(env, store)
    async with SQLAlchemyUnitOfWork(adapter) as uow:
        first = await repo.create(Order(item="pen", quantity=3), idempotency_key="db-key")
        await uow.commit()
    async with SQLAlchemyUnitOfWork(adapter) as uow:
        again = await repo.create(Order(item="pen", quantity=3), idempotency_key="db-key")
        await uow.commit()
    assert again.id == first.id
    assert await _rows(env) == 1


async def test_database_store_rolls_back_record_with_the_insert(env: Setup) -> None:
    adapter, _, store = env
    repo = _repo(env, store)
    async with SQLAlchemyUnitOfWork(adapter) as uow:
        await repo.create(Order(item="pen", quantity=3), idempotency_key="db-key")
        await uow.rollback()
    # The key was released with the rollback, so the retry really inserts.
    async with SQLAlchemyUnitOfWork(adapter) as uow:
        await repo.create(Order(item="pen", quantity=3), idempotency_key="db-key")
        await uow.commit()
    assert await _rows(env) == 1


async def test_tenant_scoped_repository_passes_the_key_through(env: Setup) -> None:
    scoped = TenantScopedRepository(_cache_repo(env))
    with tenant_scope("t1"):
        first = await scoped.create(Order(item="book", quantity=1), idempotency_key="k1")
        again = await scoped.create(Order(item="book", quantity=1), idempotency_key="k1")
    assert again.id == first.id
    assert await _rows(env) == 1


async def test_same_key_on_another_table_is_a_conflict_not_a_replay(env: Setup) -> None:
    adapter, plain, _ = env
    guard = IdempotencyManager(FakeCache())  # type: ignore[arg-type]
    first = SQLAlchemyRepository(adapter, plain.table, Order, idempotency=guard)
    other_table = plain.table.to_metadata(MetaData(), name="orders_archive")
    other = SQLAlchemyRepository(adapter, other_table, Order, idempotency=guard)
    await first.create(Order(item="book", quantity=1), idempotency_key="k1")
    with pytest.raises(IdempotencyConflictError):
        await other.create(Order(item="book", quantity=1), idempotency_key="k1")


async def test_keyless_create_does_not_fingerprint(env: Setup, monkeypatch: pytest.MonkeyPatch) -> None:
    repo = _cache_repo(env)

    def boom(entity: Order) -> dict[str, Any]:
        raise AssertionError("fingerprint built without a key")

    monkeypatch.setattr(repo, "_entity_fingerprint", boom)
    await repo.create(Order(item="book", quantity=1))
    await repo.bulk_create([Order(item="book", quantity=1)])
    assert await _rows(env) == 2
