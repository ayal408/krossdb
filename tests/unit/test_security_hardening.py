"""Regression tests for the security fixes: Mongo operator injection, Qdrant
cross-tenant overwrite, values in error messages, tenant-scoped idempotency
keys and log masking."""

from __future__ import annotations

import json
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from sqlalchemy import create_engine, text

from krossdb.core.context import tenant_scope
from krossdb.core.exception_mapper import translate_exceptions, translate_sync
from krossdb.core.exceptions import DuplicateRecordError, KrossDBError, ValidationError_
from krossdb.core.idempotency import IdempotencyManager
from krossdb.core.logging import _mask_sensitive_data
from krossdb.models.base import Entity
from krossdb.multitenancy.context import TenantScopedRepository
from krossdb.repositories.document_repository import MongoDBRepository, _criteria_to_query
from krossdb.repositories.vector_repository import QdrantRepository
from tests.unit.test_idempotency import FakeCache

pytestmark = pytest.mark.unit


# --- MongoDB operator injection ------------------------------------------------


def test_mongo_equality_value_is_never_read_as_an_operator() -> None:
    query = _criteria_to_query({"password_hash": {"$ne": None}})

    assert query == {"password_hash": {"$eq": {"$ne": None}}}


@pytest.mark.parametrize("field", ["$where", "$or", "$expr", "", "a\0b"])
def test_mongo_rejects_operator_like_field_names(field: str) -> None:
    with pytest.raises(ValidationError_):
        _criteria_to_query({field: "sleep(5000)"})


async def test_mongo_update_rejects_operator_like_keys() -> None:
    collection = MagicMock()
    collection.update_one = AsyncMock()
    db = MagicMock()
    db.__getitem__.return_value = collection
    cm = MagicMock()
    cm.__aenter__ = AsyncMock(return_value=db)
    cm.__aexit__ = AsyncMock(return_value=False)
    adapter = MagicMock()
    adapter.acquire.return_value = cm

    class Doc(Entity):
        name: str

    repo = MongoDBRepository(adapter, "docs", Doc)
    with pytest.raises(ValidationError_):
        await repo.update("id-1", {"$where": "x"})
    collection.update_one.assert_not_awaited()


# --- Qdrant: create must not overwrite an existing point -----------------------


class Embedded(Entity):
    name: str
    vector: list[float]


@pytest.fixture
def qdrant() -> tuple[QdrantRepository, MagicMock]:
    client = MagicMock()
    client.retrieve = AsyncMock(return_value=[])
    client.upsert = AsyncMock()
    cm = MagicMock()
    cm.__aenter__ = AsyncMock(return_value=client)
    cm.__aexit__ = AsyncMock(return_value=False)
    adapter = MagicMock()
    adapter.acquire.return_value = cm
    return QdrantRepository(adapter, "points", Embedded), client


async def test_qdrant_create_refuses_an_existing_id(qdrant) -> None:
    repo, client = qdrant
    victim = Embedded(name="tenant-a", vector=[0.1], tenant_id="a")
    client.retrieve.return_value = [SimpleNamespace(id=str(victim.id))]

    attacker = Embedded(id=victim.id, name="overwrite", vector=[0.9])
    with tenant_scope("b"), pytest.raises(DuplicateRecordError):
        await TenantScopedRepository(repo).create(attacker)
    client.upsert.assert_not_awaited()


async def test_qdrant_bulk_create_skips_existing_and_duplicate_ids(qdrant) -> None:
    repo, client = qdrant
    existing = Embedded(name="old", vector=[0.1])
    fresh = Embedded(name="new", vector=[0.2])
    again = Embedded(id=fresh.id, name="dup", vector=[0.3])
    client.retrieve.return_value = [SimpleNamespace(id=str(existing.id))]

    result = await repo.bulk_create([existing, fresh, again])

    assert result.succeeded == [fresh]
    assert set(result.failed) == {0, 2}
    (_, kwargs) = client.upsert.call_args
    assert [p.id for p in kwargs["points"]] == [str(fresh.id)]


# --- Values must not leak into exception messages ------------------------------


def test_sqlalchemy_error_message_has_no_parameter_values() -> None:
    engine = create_engine("sqlite://")
    try:
        with (
            engine.connect() as conn,
            pytest.raises(KrossDBError) as info,
            translate_exceptions(op="t"),
        ):
            conn.execute(text("SELECT * FROM missing WHERE pw = :p"), {"p": "hunter2-secret"})
    finally:
        engine.dispose()
    assert "hunter2-secret" not in str(info.value)
    assert "no such table" in str(info.value)


def test_unique_violation_message_drops_postgres_detail_line() -> None:
    from sqlalchemy.exc import IntegrityError

    orig = Exception(
        'duplicate key value violates unique constraint "users_email_key"\n'
        "DETAIL:  Key (email)=(someone@example.com) already exists."
    )
    error = IntegrityError("INSERT INTO users (email) VALUES (%s)", ("someone@example.com",), orig)

    mapped = translate_sync(error)

    assert isinstance(mapped, DuplicateRecordError)
    assert "someone@example.com" not in str(mapped)
    assert "users_email_key" in str(mapped)


def test_mongo_duplicate_key_message_drops_the_key_values() -> None:
    from pymongo.errors import DuplicateKeyError

    error = DuplicateKeyError(
        'E11000 duplicate key error collection: app.users index: email_1 dup key: { email: "x@y.io" }',
        11000,
        {"keyValue": {"email": "x@y.io"}},
    )

    mapped = translate_sync(error)

    assert isinstance(mapped, DuplicateRecordError)
    assert "x@y.io" not in str(mapped)


# --- Idempotency keys are kept per tenant --------------------------------------


async def test_idempotency_manager_keeps_keys_per_tenant() -> None:
    manager = IdempotencyManager(FakeCache())
    calls: list[str] = []

    def op(name: str) -> Any:
        async def run() -> Embedded:
            calls.append(name)
            return Embedded(name=name, vector=[0.0])

        return run

    with tenant_scope("a"):
        first = await manager.run("same-key", {"x": 1}, op("a"), Embedded)
    with tenant_scope("b"):
        second = await manager.run("same-key", {"x": 1}, op("b"), Embedded)

    assert calls == ["a", "b"]
    assert first.name == "a" and second.name == "b"


# --- Log masking ---------------------------------------------------------------


def test_log_masking_covers_dsn_urls_and_nested_values() -> None:
    event = {
        "event": "connect",
        "dsn": "postgresql://app:pw@localhost/db",
        "target": "postgresql://app:s3cret@localhost:5432/db",
        "nodes": [{"password": "p1"}, {"meta": {"token": "t1"}}],
    }

    masked = _mask_sensitive_data(None, "info", dict(event))
    rendered = json.dumps(masked)

    for secret in ("pw@", "s3cret", "p1", "t1"):
        assert secret not in rendered
    assert "localhost:5432/db" in masked["target"]


def test_log_masking_handles_namedtuples() -> None:
    from collections import namedtuple

    endpoint = namedtuple("Endpoint", "host port")
    masked = _mask_sensitive_data(None, "info", {"event": "x", "ep": endpoint("a@b.io", 5432)})

    assert masked["ep"] == ("***REDACTED***", 5432)
