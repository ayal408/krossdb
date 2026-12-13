"""Integration tests against a real MySQL container (via Testcontainers).

The same ``SQLAlchemyRepository`` + ``SQLAlchemyUnitOfWork`` path that
tests/integration/test_postgres_container.py checks against Postgres, here
against MySQL 8 through ``MySQLAdapter`` and the asyncmy driver.
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator

import pytest
import pytest_asyncio
from sqlalchemy import Column, DateTime, Integer, MetaData, String, Table, Uuid, text

pytest.importorskip("asyncmy")
pytest.importorskip("sqlalchemy.ext.asyncio")

from krossdb.adapters.relational.mysql import MySQLAdapter
from krossdb.core.config import ConnectionConfig, NodeConfig
from krossdb.core.enums import DatabaseKind, RoutingRole
from krossdb.core.exceptions import DuplicateRecordError, RecordNotFoundError
from krossdb.models.base import Entity
from krossdb.repositories.relational_repository import SQLAlchemyRepository
from krossdb.uow.sqlalchemy_uow import SQLAlchemyUnitOfWork

_metadata = MetaData()
_widgets_table = Table(
    "widgets_mysql_it",
    _metadata,
    Column("id", Uuid, primary_key=True),
    Column("tenant_id", String(64), nullable=True),
    Column("created_at", DateTime(timezone=True)),
    Column("updated_at", DateTime(timezone=True)),
    Column("version", Integer),
    # MySQL needs a length on VARCHAR, and on any column with a unique index.
    Column("name", String(191), unique=True),
    Column("quantity", Integer),
)


class Widget(Entity):
    name: str
    quantity: int = 0


@pytest_asyncio.fixture
async def mysql_adapter(mysql_dsn: str) -> AsyncIterator[MySQLAdapter]:
    config = ConnectionConfig(
        name="mysql-it",
        kind=DatabaseKind.MYSQL,
        nodes=[NodeConfig(dsn=mysql_dsn, role=RoutingRole.MASTER)],
    )
    adapter = MySQLAdapter(config)
    await adapter.connect()
    async with adapter.acquire() as session:
        await session.run_sync(lambda s: _metadata.create_all(s.connection(), checkfirst=True))
        await session.commit()
    yield adapter
    await adapter.disconnect()


@pytest.fixture
def widget_repo(mysql_adapter: MySQLAdapter) -> SQLAlchemyRepository:
    return SQLAlchemyRepository(mysql_adapter, _widgets_table, Widget)


async def test_can_connect_and_run_a_query(mysql_adapter: MySQLAdapter) -> None:
    async with mysql_adapter.acquire() as session:
        result = await session.execute(text("SELECT 1"))
        assert result.scalar_one() == 1


async def test_health_check_against_real_mysql(mysql_adapter: MySQLAdapter) -> None:
    result = await mysql_adapter.health_check()

    assert str(result.status) == "healthy"


async def test_repository_crud_round_trip(widget_repo: SQLAlchemyRepository) -> None:
    widget = Widget(name=f"alpha-{uuid.uuid4()}", quantity=1)

    await widget_repo.create(widget)
    fetched = await widget_repo.get_by_id(widget.id)
    assert fetched is not None and fetched.name == widget.name

    updated = await widget_repo.update(widget.id, {"quantity": 9})
    assert updated.quantity == 9

    assert await widget_repo.delete(widget.id) is True
    assert await widget_repo.get_by_id(widget.id) is None


async def test_repository_unique_violation_maps_to_duplicate_record_error(
    widget_repo: SQLAlchemyRepository,
) -> None:
    name = f"dup-{uuid.uuid4()}"
    await widget_repo.create(Widget(name=name, quantity=1))

    with pytest.raises(DuplicateRecordError):
        await widget_repo.create(Widget(name=name, quantity=2))


async def test_repository_update_missing_raises_record_not_found(
    widget_repo: SQLAlchemyRepository,
) -> None:
    with pytest.raises(RecordNotFoundError):
        await widget_repo.update(uuid.uuid4(), {"quantity": 1})


async def test_uow_commit_and_rollback_against_real_mysql(
    mysql_adapter: MySQLAdapter, widget_repo: SQLAlchemyRepository
) -> None:
    committed = Widget(name=f"committed-{uuid.uuid4()}", quantity=1)
    rolled_back = Widget(name=f"rolledback-{uuid.uuid4()}", quantity=1)

    async with SQLAlchemyUnitOfWork(mysql_adapter) as uow:
        await widget_repo.create(committed)
        await uow.commit()
    assert await widget_repo.get_by_id(committed.id) is not None

    async with SQLAlchemyUnitOfWork(mysql_adapter) as uow:
        await widget_repo.create(rolled_back)
        await uow.rollback()
    assert await widget_repo.get_by_id(rolled_back.id) is None
