"""Integration tests against a real Postgres container (via Testcontainers).

Two layers: a raw-SQLAlchemy smoke test proving the fixture/exception-mapper
wiring works, and full end-to-end tests of ``PostgresAdapter`` +
``SQLAlchemyRepository`` + ``SQLAlchemyUnitOfWork`` against the real database
— the same code path exercised against SQLite in
tests/unit/test_relational_repository_sqlite.py, here proving it also works
against real Postgres wire behavior (real constraint errors, real
transactions).
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator

import pytest
import pytest_asyncio
from sqlalchemy import Column, DateTime, Integer, MetaData, String, Table, Text, Uuid, select, text

pytest.importorskip("asyncpg")
pytest.importorskip("sqlalchemy.ext.asyncio")

from krossdb.adapters.relational.postgres import PostgresAdapter
from krossdb.core.config import ConnectionConfig, NodeConfig
from krossdb.core.enums import DatabaseKind, RoutingRole
from krossdb.core.exception_mapper import translate_exceptions
from krossdb.core.exceptions import DuplicateRecordError
from krossdb.events.outbox import SQLAlchemyOutboxStore
from krossdb.events.relay import OutboxRelay
from krossdb.interfaces.events import DomainEvent, OutboxRecord
from krossdb.repositories.relational_repository import SQLAlchemyRepository
from krossdb.uow.idempotency import SQLAlchemyIdempotencyStore
from krossdb.uow.sqlalchemy_uow import SQLAlchemyUnitOfWork
from tests.integration import _relational_cases as cases
from tests.integration._relational_cases import Widget

_metadata = MetaData()
_idem_table_name = "krossdb_idempotency_pg_it"
_widgets_table = Table(
    "widgets_pg_it",
    _metadata,
    Column("id", Uuid, primary_key=True),
    Column("tenant_id", String, nullable=True),
    # timezone=True: Entity.created_at/updated_at are tz-aware (datetime.now(UTC));
    # asyncpg rejects binding a tz-aware value into a naive TIMESTAMP column.
    Column("created_at", DateTime(timezone=True)),
    Column("updated_at", DateTime(timezone=True)),
    Column("version", Integer),
    Column("name", String, unique=True),
    Column("quantity", Integer),
)

_outbox_table = Table(
    "outbox_pg_it",
    _metadata,
    Column("id", String, primary_key=True),
    Column("event_type", String, nullable=False),
    Column("payload", Text, nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False),
    Column("published_at", DateTime(timezone=True), nullable=True),
    Column("attempts", Integer, nullable=False),
)

# Separate from _outbox_table: other tests leave unpublished rows there.
_relay_outbox_table = Table(
    "outbox_relay_pg_it",
    _metadata,
    Column("id", String, primary_key=True),
    Column("event_type", String, nullable=False),
    Column("payload", Text, nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False),
    Column("published_at", DateTime(timezone=True), nullable=True),
    Column("attempts", Integer, nullable=False),
)


class WidgetCreated(DomainEvent):
    widget_id: str


async def test_can_connect_and_run_a_query(postgres_dsn: str) -> None:
    from sqlalchemy.ext.asyncio import create_async_engine

    engine = create_async_engine(postgres_dsn)
    try:
        async with engine.connect() as conn:
            result = await conn.execute(text("SELECT 1"))
            assert result.scalar_one() == 1
    finally:
        await engine.dispose()


async def test_integrity_violation_is_mapped_to_duplicate_record_error(postgres_dsn: str) -> None:
    from sqlalchemy.ext.asyncio import create_async_engine

    engine = create_async_engine(postgres_dsn)
    try:
        async with engine.begin() as conn:
            await conn.execute(
                text("CREATE TABLE IF NOT EXISTS raw_widgets_it (id INT PRIMARY KEY)")
            )
            await conn.execute(
                text("INSERT INTO raw_widgets_it (id) VALUES (1) ON CONFLICT DO NOTHING")
            )

        with pytest.raises(DuplicateRecordError):
            async with engine.begin() as conn:
                with translate_exceptions(op="insert"):
                    await conn.execute(text("INSERT INTO raw_widgets_it (id) VALUES (1)"))
    finally:
        await engine.dispose()


@pytest_asyncio.fixture
async def pg_adapter(postgres_dsn: str) -> AsyncIterator[PostgresAdapter]:
    config = ConnectionConfig(
        name="pg-it",
        kind=DatabaseKind.POSTGRESQL,
        nodes=[NodeConfig(dsn=postgres_dsn, role=RoutingRole.MASTER)],
    )
    adapter = PostgresAdapter(config)
    await adapter.connect()
    async with adapter.acquire() as session:
        await session.run_sync(lambda s: _metadata.create_all(s.connection(), checkfirst=True))
    yield adapter
    await adapter.disconnect()


@pytest.fixture
def widget_repo(pg_adapter: PostgresAdapter) -> SQLAlchemyRepository:
    return SQLAlchemyRepository(pg_adapter, _widgets_table, Widget)


async def test_repository_crud_round_trip(widget_repo: SQLAlchemyRepository) -> None:
    await cases.check_crud_round_trip(widget_repo)



async def test_repository_unique_violation_maps_to_duplicate_record_error(
    widget_repo: SQLAlchemyRepository,
) -> None:
    await cases.check_unique_violation_maps_to_duplicate(widget_repo)



async def test_repository_update_missing_raises_record_not_found(
    widget_repo: SQLAlchemyRepository,
) -> None:
    await cases.check_update_missing_raises_not_found(widget_repo)



async def test_bulk_create_partial_success_against_real_postgres(
    widget_repo: SQLAlchemyRepository,
) -> None:
    name = f"bulk-dup-{uuid.uuid4()}"
    w1 = Widget(name=name, quantity=1)
    w2 = Widget(name=name, quantity=2)  # unique-constraint collision
    w3 = Widget(name=f"bulk-ok-{uuid.uuid4()}", quantity=3)

    result = await widget_repo.bulk_create([w1, w2, w3])

    assert result.success_count == 2
    assert result.failure_count == 1
    assert await widget_repo.get_by_id(w1.id) is not None
    assert await widget_repo.get_by_id(w3.id) is not None


async def test_uow_commit_and_rollback_against_real_postgres(
    pg_adapter: PostgresAdapter, widget_repo: SQLAlchemyRepository
) -> None:
    await cases.check_uow_commit_and_rollback(pg_adapter, widget_repo)



async def test_health_check_against_real_postgres(pg_adapter: PostgresAdapter) -> None:
    await cases.check_health(pg_adapter)



async def test_uow_outbox_event_and_business_row_commit_atomically(
    pg_adapter: PostgresAdapter, widget_repo: SQLAlchemyRepository
) -> None:
    widget = Widget(name=f"outbox-commit-{uuid.uuid4()}", quantity=1)
    event = WidgetCreated(widget_id=str(widget.id))
    store = SQLAlchemyOutboxStore(pg_adapter, _outbox_table)

    async with SQLAlchemyUnitOfWork(pg_adapter, outbox_store=store) as uow:
        await widget_repo.create(widget)
        uow.register_event(event)
        await uow.commit()

    assert await widget_repo.get_by_id(widget.id) is not None
    async with pg_adapter.acquire() as session:
        row = (await session.execute(
            select(_outbox_table).where(_outbox_table.c.id == str(event.event_id))
        )).mappings().one()
    assert row["event_type"] == "WidgetCreated"
    assert str(widget.id) in row["payload"]


async def test_uow_outbox_event_and_business_row_roll_back_atomically(
    pg_adapter: PostgresAdapter, widget_repo: SQLAlchemyRepository
) -> None:
    widget = Widget(name=f"outbox-rollback-{uuid.uuid4()}", quantity=1)
    event = WidgetCreated(widget_id=str(widget.id))
    store = SQLAlchemyOutboxStore(pg_adapter, _outbox_table)

    async with SQLAlchemyUnitOfWork(pg_adapter, outbox_store=store) as uow:
        await widget_repo.create(widget)
        uow.register_event(event)
        await uow.rollback()

    assert await widget_repo.get_by_id(widget.id) is None
    async with pg_adapter.acquire() as session:
        rows = (await session.execute(
            select(_outbox_table).where(_outbox_table.c.id == str(event.event_id))
        )).all()
    assert rows == []


async def test_concurrent_relays_publish_disjoint_batches(pg_adapter: PostgresAdapter) -> None:
    store = SQLAlchemyOutboxStore(pg_adapter, _relay_outbox_table)
    async with pg_adapter.acquire() as session:
        await session.execute(_relay_outbox_table.delete())
    await store.save([OutboxRecord(event_type="WidgetCreated", payload={"i": i}) for i in range(6)])

    first_claimed = asyncio.Event()
    release_first = asyncio.Event()
    published_a: list[int] = []
    published_b: list[int] = []

    async def publish_a(record: OutboxRecord) -> None:
        published_a.append(record.payload["i"])
        first_claimed.set()
        await release_first.wait()

    async def publish_b(record: OutboxRecord) -> None:
        published_b.append(record.payload["i"])

    relay_a = asyncio.create_task(OutboxRelay(store, publish_a, batch_size=3).run_once())
    await asyncio.wait_for(first_claimed.wait(), timeout=10)
    # Relay A still holds its batch's row locks. Without SKIP LOCKED, B would
    # either block on them (timing out here) or publish the same records.
    await asyncio.wait_for(OutboxRelay(store, publish_b, batch_size=3).run_once(), timeout=10)
    release_first.set()
    await asyncio.wait_for(relay_a, timeout=10)

    assert not set(published_a) & set(published_b)
    assert sorted(published_a + published_b) == list(range(6))
    assert await store.fetch_unpublished() == []


async def test_idempotency_store_runs_concurrent_duplicates_exactly_once(
    pg_adapter: PostgresAdapter, widget_repo: SQLAlchemyRepository
) -> None:
    """Two concurrent requests with one key: one runs, the other gets its stored result."""
    from krossdb.uow.idempotency import idempotency_table

    metadata = MetaData()
    store = SQLAlchemyIdempotencyStore(
        pg_adapter, table=idempotency_table(metadata, f"{_idem_table_name}_{uuid.uuid4().hex[:8]}")
    )
    async with pg_adapter.acquire() as session:
        await session.run_sync(lambda s: metadata.create_all(s.connection()))

    calls = 0
    name = f"idem-{uuid.uuid4().hex[:8]}"

    async def create_widget() -> Widget:
        nonlocal calls
        calls += 1
        widget = await widget_repo.create(Widget(name=name, quantity=1))
        await asyncio.sleep(0.3)  # hold the claim so the other request must wait on it
        return widget

    async def request() -> Widget:
        async with SQLAlchemyUnitOfWork(pg_adapter) as uow:
            result = await store.run("same-key", {"name": name}, create_widget, Widget)
            await uow.commit()
            return result

    first, second = await asyncio.gather(request(), request())

    assert calls == 1
    assert first == second
    assert (await widget_repo.count({"name": name})) == 1


async def test_allocate_next_number_is_unique_under_concurrency(pg_adapter: PostgresAdapter) -> None:
    from sqlalchemy import insert

    from krossdb.uow.numbering import allocate_next_number

    metadata = MetaData()
    lines = Table(
        f"order_lines_pg_it_{uuid.uuid4().hex[:8]}",
        metadata,
        Column("id", Integer, primary_key=True),
        Column("order_id", String(36), nullable=False),
        Column("line_no", Integer, nullable=False),
    )
    async with pg_adapter.acquire() as session:
        await session.run_sync(lambda s: metadata.create_all(s.connection()))

    async def add_line(order_id: str) -> int:
        async with SQLAlchemyUnitOfWork(pg_adapter) as uow:
            number = await allocate_next_number(pg_adapter, lines, "line_no", scope={"order_id": order_id})
            async with pg_adapter.acquire() as session:
                await session.execute(insert(lines).values(order_id=order_id, line_no=number))
            await asyncio.sleep(0.05)
            await uow.commit()
        return number

    a = await asyncio.gather(*(add_line("A") for _ in range(5)))
    b = await asyncio.gather(*(add_line("B") for _ in range(2)))

    assert sorted(a) == [1, 2, 3, 4, 5]
    assert sorted(b) == [1, 2]
