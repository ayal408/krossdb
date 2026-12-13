"""Integration tests against a real MySQL container (via Testcontainers).

The same ``SQLAlchemyRepository`` + ``SQLAlchemyUnitOfWork`` path that
tests/integration/test_postgres_container.py checks against Postgres, here
against MySQL 8 through ``MySQLAdapter`` and the asyncmy driver.
"""

from __future__ import annotations

from collections.abc import AsyncIterator

import pytest
import pytest_asyncio
from sqlalchemy import Column, DateTime, Integer, MetaData, String, Table, Uuid, text

pytest.importorskip("asyncmy")
pytest.importorskip("sqlalchemy.ext.asyncio")

from krossdb.adapters.relational.mysql import MySQLAdapter
from krossdb.core.config import ConnectionConfig, NodeConfig
from krossdb.core.enums import DatabaseKind, RoutingRole
from krossdb.repositories.relational_repository import SQLAlchemyRepository
from tests.integration import _relational_cases as cases
from tests.integration._relational_cases import Widget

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
    await cases.check_health(mysql_adapter)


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


async def test_uow_commit_and_rollback_against_real_mysql(
    mysql_adapter: MySQLAdapter, widget_repo: SQLAlchemyRepository
) -> None:
    await cases.check_uow_commit_and_rollback(mysql_adapter, widget_repo)
