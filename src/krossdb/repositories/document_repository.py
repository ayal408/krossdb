"""Generic repository over a MongoDB collection, backed by :class:`MongoDBAdapter`.

Every entity's ``id`` field is stored verbatim (via Pydantic JSON-mode
serialization, so a UUID becomes its string form) as a regular indexed field
rather than overloading Mongo's special ``_id``, so id types stay consistent
across relational/document/vector backends. Callers are expected to create a
unique index on the id field themselves (e.g. via the CLI's schema command or
their own migration).
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from typing import Any

from pymongo import ASCENDING, DESCENDING

from krossdb.adapters.document.mongodb import MongoDBAdapter
from krossdb.core.exception_mapper import translate_exceptions
from krossdb.core.exceptions import (
    KrossDBError,
    RecordNotFoundError,
    UnsupportedOperationError,
    ValidationError_,
)
from krossdb.interfaces.repository import (
    AbstractRepository,
    BulkResult,
    FieldFilter,
    IdempotencyGuard,
    Operator,
    Page,
    SortSpec,
    Specification,
    TId,
    TModel,
    _normalize_criteria,
    _validate_page_args,
)

_MONGO_OPERATORS: dict[Operator, str] = {
    Operator.NE: "$ne",
    Operator.GT: "$gt",
    Operator.GTE: "$gte",
    Operator.LT: "$lt",
    Operator.LTE: "$lte",
    Operator.IN: "$in",
    Operator.NOT_IN: "$nin",
}


def _check_field_name(field: str) -> str:
    """Reject field names MongoDB would read as an operator (``$where``, ``$or``...).

    Criteria and ``update`` changes often come from request JSON; a key such as
    ``$where`` would otherwise reach the top level of the query and run there.
    """

    if not isinstance(field, str) or not field or field.startswith("$") or "\0" in field:
        raise ValidationError_(
            f"Invalid field name {field!r} for the document adapter",
            context={"field": str(field)},
        )
    return field


def _clause_for_filter(filt: FieldFilter) -> Any:
    _check_field_name(filt.field)
    operator = filt.operator
    value = filt.value
    if operator is Operator.EQ:
        # Always $eq: a bare value that is itself a dict such as {"$ne": None}
        # would otherwise be read by MongoDB as an operator, not as data.
        return {"$eq": value}
    if operator is Operator.IS_NULL:
        # Only an explicit False means "is not null", matching the relational
        # adapter: FieldFilter.value defaults to None, and a bare IS_NULL
        # filter must not silently flip to its opposite on this backend.
        # `{field: None}` already matches a missing field too, which is the
        # usual meaning of "is null"; `$ne: None` excludes both missing and null.
        return {"$ne": None} if value is False else None
    if operator is Operator.CONTAINS:
        return {"$regex": re.escape(str(value))}
    if operator in _MONGO_OPERATORS:
        return {_MONGO_OPERATORS[operator]: value}
    raise UnsupportedOperationError(
        f"Operator {operator!r} is not supported by the document adapter"
    )


def _criteria_to_query(criteria: Mapping[str, Any] | Specification | None) -> dict[str, Any]:
    query: dict[str, Any] = {}
    extra_clauses: list[dict[str, Any]] = []
    for filt in _normalize_criteria(criteria):
        clause = _clause_for_filter(filt)
        existing = query.get(filt.field)
        if filt.field not in query:
            query[filt.field] = clause
        elif (
            isinstance(existing, dict)
            and isinstance(clause, dict)
            and existing.keys().isdisjoint(clause)
        ):
            # Merge only when the operator keys don't overlap; an overlap (or
            # a non-mergeable scalar clause) would otherwise silently
            # overwrite the earlier constraint instead of AND-ing it in.
            query[filt.field] = {**existing, **clause}
        else:
            extra_clauses.append({filt.field: clause})
    if extra_clauses:
        return {"$and": [query, *extra_clauses]} if query else {"$and": extra_clauses}
    return query


class MongoDBRepository(AbstractRepository[TModel, TId]):
    def __init__(
        self,
        adapter: MongoDBAdapter,
        collection_name: str,
        model: type[TModel],
        *,
        id_field: str = "id",
        idempotency: IdempotencyGuard | None = None,
    ) -> None:
        self.adapter = adapter
        self.collection_name = collection_name
        self.model = model
        self.id_field = id_field
        self.idempotency = idempotency

    def _idempotency_resource(self) -> str:
        return f"{self.adapter.config.name}:{self.collection_name}"

    def _doc_to_model(self, doc: Mapping[str, Any]) -> TModel:
        clean = dict(doc)
        clean.pop("_id", None)
        return self.model.model_validate(clean)

    def _entity_to_doc(self, entity: TModel) -> dict[str, Any]:
        return entity.model_dump(mode="json")

    async def get_by_id(self, id_: TId) -> TModel | None:
        async def _read() -> Mapping[str, Any] | None:
            async with self.adapter.acquire() as db:
                with translate_exceptions(collection=self.collection_name, op="get_by_id"):
                    doc: Mapping[str, Any] | None = await db[self.collection_name].find_one(
                        {self.id_field: str(id_)}
                    )
                    return doc

        doc = await self.adapter.run_read(_read, operation_name=f"{self.collection_name}.get_by_id")
        return self._doc_to_model(doc) if doc else None

    async def create(self, entity: TModel, *, idempotency_key: str | None = None) -> TModel:
        return await self._create_once(entity, idempotency_key, self._create)

    async def _create(self, entity: TModel) -> TModel:
        async with self.adapter.acquire() as db:
            with translate_exceptions(collection=self.collection_name, op="create"):
                await db[self.collection_name].insert_one(self._entity_to_doc(entity))
        return entity

    def _id_and_extra_query(
        self, id_: TId, extra_criteria: Specification | None
    ) -> dict[str, Any]:
        return _criteria_to_query(
            [
                FieldFilter(field=self.id_field, operator=Operator.EQ, value=str(id_)),
                *(extra_criteria or []),
            ]
        )

    async def update(
        self,
        id_: TId,
        changes: Mapping[str, Any],
        *,
        extra_criteria: Specification | None = None,
    ) -> TModel:
        query = self._id_and_extra_query(id_, extra_criteria)
        async with self.adapter.acquire() as db:
            with translate_exceptions(collection=self.collection_name, op="update"):
                result = await db[self.collection_name].update_one(
                    query, {"$set": {_check_field_name(k): v for k, v in changes.items()}}
                )
        if result.matched_count == 0:
            # Indistinguishable from "id doesn't exist": a document that
            # exists but fails extra_criteria must not leak its existence.
            raise RecordNotFoundError(self.model.__name__, id_)
        updated = await self.get_by_id(id_)
        assert updated is not None  # matched_count > 0 guarantees the document exists
        return updated

    async def delete(self, id_: TId, *, extra_criteria: Specification | None = None) -> bool:
        query = self._id_and_extra_query(id_, extra_criteria)
        async with self.adapter.acquire() as db:
            with translate_exceptions(collection=self.collection_name, op="delete"):
                result = await db[self.collection_name].delete_one(query)
        return result.deleted_count > 0

    async def find(
        self,
        criteria: Mapping[str, Any] | Specification | None = None,
        *,
        limit: int = 50,
        offset: int = 0,
        sort: Sequence[SortSpec] | None = None,
    ) -> Page[TModel]:
        _validate_page_args(limit, offset)
        query = _criteria_to_query(criteria)
        sort_keys = [(s.field, DESCENDING if s.descending else ASCENDING) for s in sort or ()]
        if self.id_field not in {s.field for s in sort or ()}:
            # skip/limit without a total order can repeat or skip documents
            # across pages; the (unique) id field is a cheap tie-breaker.
            sort_keys.append((self.id_field, ASCENDING))

        async def _read() -> tuple[int, list[Mapping[str, Any]]]:
            async with self.adapter.acquire() as db:
                collection = db[self.collection_name]
                with translate_exceptions(collection=self.collection_name, op="find"):
                    total: int = await collection.count_documents(query)
                    cursor = collection.find(query).sort(sort_keys).skip(offset).limit(limit)
                    return total, [doc async for doc in cursor]

        total, docs = await self.adapter.run_read(_read, operation_name=f"{self.collection_name}.find")
        return Page(
            items=[self._doc_to_model(doc) for doc in docs], total=total, limit=limit, offset=offset
        )

    async def count(self, criteria: Mapping[str, Any] | Specification | None = None) -> int:
        query = _criteria_to_query(criteria)

        async def _read() -> int:
            async with self.adapter.acquire() as db:
                with translate_exceptions(collection=self.collection_name, op="count"):
                    return int(await db[self.collection_name].count_documents(query))

        return await self.adapter.run_read(_read, operation_name=f"{self.collection_name}.count")

    async def bulk_create(
        self, entities: Sequence[TModel], *, idempotency_key: str | None = None
    ) -> BulkResult[TModel]:
        return await self._bulk_create_once(entities, idempotency_key, self._bulk_create)

    async def _bulk_create(self, entities: Sequence[TModel]) -> BulkResult[TModel]:
        succeeded: list[TModel] = []
        failed: dict[int, str] = {}
        async with self.adapter.acquire() as db:
            collection = db[self.collection_name]
            for index, entity in enumerate(entities):
                try:
                    with translate_exceptions(collection=self.collection_name, op="bulk_create"):
                        await collection.insert_one(self._entity_to_doc(entity))
                    succeeded.append(entity)
                except KrossDBError as exc:
                    failed[index] = str(exc)
        return BulkResult(succeeded=succeeded, failed=failed)

    async def bulk_update(
        self,
        updates: Mapping[TId, Mapping[str, Any]],
        *,
        extra_criteria: Specification | None = None,
    ) -> BulkResult[TModel]:
        succeeded: list[TModel] = []
        failed: dict[int, str] = {}
        for index, (id_, changes) in enumerate(updates.items()):
            try:
                succeeded.append(await self.update(id_, changes, extra_criteria=extra_criteria))
            except KrossDBError as exc:
                failed[index] = str(exc)
        return BulkResult(succeeded=succeeded, failed=failed)

    async def bulk_delete(
        self, ids: Sequence[TId], *, extra_criteria: Specification | None = None
    ) -> int:
        if not ids:
            return 0
        query = _criteria_to_query(
            [
                FieldFilter(field=self.id_field, operator=Operator.IN, value=[str(i) for i in ids]),
                *(extra_criteria or []),
            ]
        )
        async with self.adapter.acquire() as db:
            with translate_exceptions(collection=self.collection_name, op="bulk_delete"):
                result = await db[self.collection_name].delete_many(query)
        return result.deleted_count


__all__ = ["MongoDBRepository"]
