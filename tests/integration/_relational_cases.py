"""Repository and Unit of Work checks shared by the real-server SQL backends.

Each ``tests/integration/test_*_container.py`` for a relational database wires
its own adapter and table, then calls these, so Postgres and MySQL are held to
the same behavior without copying the test bodies.
"""

from __future__ import annotations

import uuid
from typing import Any

import pytest

from krossdb.core.exceptions import DuplicateRecordError, RecordNotFoundError
from krossdb.models.base import Entity
from krossdb.repositories.relational_repository import SQLAlchemyRepository
from krossdb.uow.sqlalchemy_uow import SQLAlchemyUnitOfWork


class Widget(Entity):
    name: str
    quantity: int = 0


async def check_crud_round_trip(repo: SQLAlchemyRepository) -> None:
    widget = Widget(name=f"alpha-{uuid.uuid4()}", quantity=1)

    await repo.create(widget)
    fetched = await repo.get_by_id(widget.id)
    assert fetched is not None and fetched.name == widget.name

    updated = await repo.update(widget.id, {"quantity": 9})
    assert updated.quantity == 9

    assert await repo.delete(widget.id) is True
    assert await repo.get_by_id(widget.id) is None


async def check_unique_violation_maps_to_duplicate(repo: SQLAlchemyRepository) -> None:
    name = f"dup-{uuid.uuid4()}"
    await repo.create(Widget(name=name, quantity=1))

    with pytest.raises(DuplicateRecordError):
        await repo.create(Widget(name=name, quantity=2))


async def check_update_missing_raises_not_found(repo: SQLAlchemyRepository) -> None:
    with pytest.raises(RecordNotFoundError):
        await repo.update(uuid.uuid4(), {"quantity": 1})


async def check_uow_commit_and_rollback(adapter: Any, repo: SQLAlchemyRepository) -> None:
    committed = Widget(name=f"committed-{uuid.uuid4()}", quantity=1)
    rolled_back = Widget(name=f"rolledback-{uuid.uuid4()}", quantity=1)

    async with SQLAlchemyUnitOfWork(adapter) as uow:
        await repo.create(committed)
        await uow.commit()
    assert await repo.get_by_id(committed.id) is not None

    async with SQLAlchemyUnitOfWork(adapter) as uow:
        await repo.create(rolled_back)
        await uow.rollback()
    assert await repo.get_by_id(rolled_back.id) is None


async def check_health(adapter: Any) -> None:
    result = await adapter.health_check()
    assert str(result.status) == "healthy"
