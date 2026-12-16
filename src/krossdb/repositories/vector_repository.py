"""Generic repository over a Qdrant collection, backed by :class:`QdrantAdapter`.

Works with any Pydantic model that has an ``id`` field and a ``vector:
list[float]`` field; every other field becomes point payload. Beyond the
standard :class:`AbstractRepository` CRUD contract, this repository adds
:meth:`search` for similarity search, which is specific to vector stores and
has no equivalent in the relational/document repositories.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from qdrant_client.models import (
    FieldCondition,
    Filter,
    HasIdCondition,
    IsNullCondition,
    MatchAny,
    MatchExcept,
    MatchText,
    MatchValue,
    OrderBy,
    OrderByQuery,
    PayloadField,
    PointStruct,
    Range,
)

from krossdb.adapters.vector.qdrant import QdrantAdapter
from krossdb.core.exception_mapper import translate_exceptions
from krossdb.core.exceptions import (
    DuplicateRecordError,
    KrossDBError,
    RecordNotFoundError,
    UnsupportedOperationError,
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
    _matches_criteria,
    _normalize_criteria,
    _validate_page_args,
)


def _criteria_to_filter(criteria: Mapping[str, Any] | Specification | None) -> Filter | None:
    filters = _normalize_criteria(criteria)
    if not filters:
        return None
    must: list[Any] = []
    must_not: list[Any] = []
    for filt in filters:
        _add_condition(filt, must, must_not)
    return Filter(must=must or None, must_not=must_not or None)


def _add_condition(filt: FieldFilter, must: list[Any], must_not: list[Any]) -> None:
    operator = filt.operator
    value = filt.value
    if operator is Operator.EQ:
        must.append(FieldCondition(key=filt.field, match=MatchValue(value=value)))
    elif operator is Operator.NE:
        # MatchExcept's field is named `except_` in Python but aliased to the
        # reserved word `except` on the wire, so it must be constructed via
        # keyword-unpacking rather than a literal `except_=` argument.
        must.append(FieldCondition(key=filt.field, match=MatchExcept(**{"except": [value]})))
    elif operator is Operator.IN:
        must.append(FieldCondition(key=filt.field, match=MatchAny(any=list(value))))
    elif operator is Operator.NOT_IN:
        must_not.append(FieldCondition(key=filt.field, match=MatchAny(any=list(value))))
    elif operator is Operator.GT:
        must.append(FieldCondition(key=filt.field, range=Range(gt=value)))
    elif operator is Operator.GTE:
        must.append(FieldCondition(key=filt.field, range=Range(gte=value)))
    elif operator is Operator.LT:
        must.append(FieldCondition(key=filt.field, range=Range(lt=value)))
    elif operator is Operator.LTE:
        must.append(FieldCondition(key=filt.field, range=Range(lte=value)))
    elif operator is Operator.CONTAINS:
        # MatchText tokenizes and requires a full-text index on the field; it is
        # the closest Qdrant equivalent to a substring filter.
        must.append(FieldCondition(key=filt.field, match=MatchText(text=str(value))))
    elif operator is Operator.IS_NULL:
        # Only an explicit False means "is not null" (FieldFilter.value
        # defaults to None), matching the relational and document adapters.
        condition = IsNullCondition(is_null=PayloadField(key=filt.field))
        (must_not if value is False else must).append(condition)
    else:
        raise UnsupportedOperationError(
            f"Operator {operator!r} is not supported by the vector adapter"
        )


def _points_selector(id_: TId, extra_criteria: Specification | None) -> Any:
    """A points selector scoped to a single id, ANDing in ``extra_criteria`` if given.

    Plain ``[str(id_)]`` (Qdrant's fast path) when there's nothing extra to
    enforce; otherwise a server-side :class:`Filter` combining
    :class:`HasIdCondition` with the extra conditions, so the mutation itself
    is atomically scoped rather than relying on a prior, separate read.
    """

    if not extra_criteria:
        return [str(id_)]
    must: list[Any] = [HasIdCondition(has_id=[str(id_)])]
    must_not: list[Any] = []
    for filt in extra_criteria:
        _add_condition(filt, must, must_not)
    return Filter(must=must, must_not=must_not or None)


class QdrantRepository(AbstractRepository[TModel, TId]):
    def __init__(
        self,
        adapter: QdrantAdapter,
        collection_name: str,
        model: type[TModel],
        *,
        idempotency: IdempotencyGuard | None = None,
    ) -> None:
        self.adapter = adapter
        self.collection_name = collection_name
        self.model = model
        self.idempotency = idempotency

    def _idempotency_resource(self) -> str:
        return f"{self.adapter.config.name}:{self.collection_name}"

    def _entity_to_point(self, entity: TModel) -> PointStruct:
        data = entity.model_dump(mode="json")
        vector = data.pop("vector")
        point_id = data.pop("id")
        return PointStruct(id=point_id, vector=vector, payload=data)

    def _point_to_model(self, point: Any) -> TModel:
        payload = dict(point.payload or {})
        payload["id"] = point.id
        payload["vector"] = getattr(point, "vector", None) or []
        return self.model.model_validate(payload)

    async def get_by_id(self, id_: TId) -> TModel | None:
        async def _read() -> list[Any]:
            async with self.adapter.acquire() as client:
                with translate_exceptions(collection=self.collection_name, op="get_by_id"):
                    return list(
                        await client.retrieve(self.collection_name, ids=[str(id_)], with_vectors=True)
                    )

        points = await self.adapter.run_read(_read, operation_name=f"{self.collection_name}.get_by_id")
        return self._point_to_model(points[0]) if points else None

    async def create(self, entity: TModel, *, idempotency_key: str | None = None) -> TModel:
        return await self._create_once(entity, idempotency_key, self._create)

    async def _existing_ids(self, client: Any, ids: Sequence[Any]) -> set[str]:
        """Ids among ``ids`` that already have a point in the collection."""

        found = await client.retrieve(
            self.collection_name, ids=list(ids), with_payload=False, with_vectors=False
        )
        return {str(point.id) for point in found}

    async def _create(self, entity: TModel) -> TModel:
        # Qdrant's upsert replaces an existing point. create() must not do that:
        # through TenantScopedRepository it would let one tenant overwrite another
        # tenant's point by reusing its id. Concurrent creates of the same id can
        # still race between this check and the write (Qdrant has no insert-only
        # write); ids should be generated server-side (Entity's default uuid4).
        point = self._entity_to_point(entity)
        async with self.adapter.acquire() as client:
            with translate_exceptions(collection=self.collection_name, op="create"):
                if await self._existing_ids(client, [point.id]):
                    raise DuplicateRecordError(
                        f"{self.model.__name__} with id {point.id!r} already exists",
                        context={"collection": self.collection_name},
                    )
                await client.upsert(self.collection_name, points=[point])
        return entity

    async def update(
        self,
        id_: TId,
        changes: Mapping[str, Any],
        *,
        extra_criteria: Specification | None = None,
    ) -> TModel:
        selector = _points_selector(id_, extra_criteria)
        async with self.adapter.acquire() as client:
            with translate_exceptions(collection=self.collection_name, op="update"):
                await client.set_payload(self.collection_name, payload=dict(changes), points=selector)
        updated = await self.get_by_id(id_)
        # A point failing extra_criteria means the filter-scoped set_payload
        # above was a no-op (Qdrant doesn't report a matched-count for a
        # Filter selector), so re-check here rather than trusting `updated`
        # exists to mean the write applied. Indistinguishable from "id
        # doesn't exist" by design: same reasoning as the relational/document
        # adapters — must not leak that a point exists under another tenant.
        if updated is None or (extra_criteria and not _matches_criteria(updated, extra_criteria)):
            raise RecordNotFoundError(self.model.__name__, id_)
        return updated

    async def delete(self, id_: TId, *, extra_criteria: Specification | None = None) -> bool:
        existing = await self.get_by_id(id_)
        if existing is None:
            return False
        selector = _points_selector(id_, extra_criteria)
        async with self.adapter.acquire() as client:
            with translate_exceptions(collection=self.collection_name, op="delete"):
                await client.delete(self.collection_name, points_selector=selector)
        # The delete call itself was already filter-scoped (a no-op if
        # `existing` failed extra_criteria); this just reports whether it
        # actually took effect.
        return await self.get_by_id(id_) is None

    async def find(
        self,
        criteria: Mapping[str, Any] | Specification | None = None,
        *,
        limit: int = 50,
        offset: int = 0,
        sort: Sequence[SortSpec] | None = None,
    ) -> Page[TModel]:
        _validate_page_args(limit, offset)
        query_filter = _criteria_to_filter(criteria)
        # Qdrant can order by one numeric or datetime payload field, which
        # needs a payload index on that field; without a sort, points come
        # back ordered by id.
        if sort and len(sort) > 1:
            raise UnsupportedOperationError("The vector adapter can sort by one field only")
        order_query = (
            OrderByQuery(
                order_by=OrderBy(key=sort[0].field, direction="desc" if sort[0].descending else "asc")
            )
            if sort
            else None
        )

        async def _read() -> tuple[list[Any], int]:
            async with self.adapter.acquire() as client:
                with translate_exceptions(collection=self.collection_name, op="find"):
                    # query_points, not scroll: scroll's `offset` is a point id
                    # to resume from, not a number of points to skip, so
                    # offset=N there silently returned the wrong page.
                    result = await client.query_points(
                        self.collection_name,
                        query=order_query,
                        query_filter=query_filter,
                        limit=limit,
                        offset=offset,
                        with_vectors=True,
                    )
                    points = result.points
                    total = await client.count(self.collection_name, count_filter=query_filter)
                    return list(points), total.count

        points, total = await self.adapter.run_read(_read, operation_name=f"{self.collection_name}.find")
        return Page(
            items=[self._point_to_model(p) for p in points],
            total=total,
            limit=limit,
            offset=offset,
        )

    async def count(self, criteria: Mapping[str, Any] | Specification | None = None) -> int:
        query_filter = _criteria_to_filter(criteria)

        async def _read() -> int:
            async with self.adapter.acquire() as client:
                with translate_exceptions(collection=self.collection_name, op="count"):
                    result = await client.count(self.collection_name, count_filter=query_filter)
                    return result.count

        return await self.adapter.run_read(_read, operation_name=f"{self.collection_name}.count")

    async def bulk_create(
        self, entities: Sequence[TModel], *, idempotency_key: str | None = None
    ) -> BulkResult[TModel]:
        return await self._bulk_create_once(entities, idempotency_key, self._bulk_create)

    async def _bulk_create(self, entities: Sequence[TModel]) -> BulkResult[TModel]:
        points = [self._entity_to_point(e) for e in entities]
        succeeded: list[TModel] = []
        failed: dict[int, str] = {}
        new_points: list[PointStruct] = []
        seen: set[str] = set()
        async with self.adapter.acquire() as client:
            with translate_exceptions(collection=self.collection_name, op="bulk_create"):
                existing = await self._existing_ids(client, [p.id for p in points]) if points else set()
                # Insert-only, like create(): never replace a point that already exists.
                for index, (entity, point) in enumerate(zip(entities, points, strict=True)):
                    key = str(point.id)
                    if key in existing or key in seen:
                        failed[index] = f"{self.model.__name__} with id {point.id!r} already exists"
                        continue
                    seen.add(key)
                    new_points.append(point)
                    succeeded.append(entity)
                if new_points:
                    await client.upsert(self.collection_name, points=new_points)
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
        if not extra_criteria:
            async with self.adapter.acquire() as client:
                with translate_exceptions(collection=self.collection_name, op="bulk_delete"):
                    await client.delete(
                        self.collection_name, points_selector=[str(i) for i in ids]
                    )
            return len(ids)  # Qdrant's delete doesn't report how many points actually existed

        # extra_criteria given: resolve which ids actually satisfy it first
        # (a single retrieve round-trip), so the returned count is exact
        # instead of the unscoped fast path's optimistic len(ids), then issue
        # one filter-scoped delete so the mutation stays atomically scoped
        # even if a race narrows `owned_ids` further between the two calls.
        async with self.adapter.acquire() as client:
            with translate_exceptions(collection=self.collection_name, op="bulk_delete"):
                points = await client.retrieve(self.collection_name, ids=[str(i) for i in ids])
                owned_ids = [
                    p.id for p in points if _matches_criteria(self._point_to_model(p), extra_criteria)
                ]
                if owned_ids:
                    must: list[Any] = [HasIdCondition(has_id=owned_ids)]
                    must_not: list[Any] = []
                    for filt in extra_criteria:
                        _add_condition(filt, must, must_not)
                    selector = Filter(must=must, must_not=must_not or None)
                    await client.delete(self.collection_name, points_selector=selector)
        return len(owned_ids)

    async def search(
        self,
        vector: Sequence[float],
        *,
        limit: int = 10,
        criteria: Mapping[str, Any] | Specification | None = None,
    ) -> list[tuple[TModel, float]]:
        """Similarity search: returns ``(entity, score)`` pairs ordered by relevance."""

        query_filter = _criteria_to_filter(criteria)

        async def _read() -> list[Any]:
            async with self.adapter.acquire() as client:
                with translate_exceptions(collection=self.collection_name, op="search"):
                    result = await client.query_points(
                        self.collection_name,
                        query=list(vector),
                        limit=limit,
                        query_filter=query_filter,
                        with_vectors=True,
                    )
                    return list(result.points)

        points = await self.adapter.run_read(_read, operation_name=f"{self.collection_name}.search")
        return [(self._point_to_model(p), p.score) for p in points]


__all__ = ["QdrantRepository"]
