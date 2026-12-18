"""Generic repository contract shared by relational, document, and vector stores.

Concrete repositories are parameterized on a Pydantic model (the domain
entity) and an id type, giving callers full static typing:

    class UserRepository(AbstractRepository[User, UUID]): ...

``create`` and ``bulk_create`` accept an optional ``idempotency_key``. It is
enforced by the :class:`IdempotencyGuard` given to the repository (for example
:class:`~krossdb.core.idempotency.IdempotencyManager` or
:class:`~krossdb.uow.idempotency.SQLAlchemyIdempotencyStore`): a replay with the
same payload returns the first result without writing again, and a replay with
a different payload raises :class:`~krossdb.core.exceptions.IdempotencyConflictError`.
Passing a key to a repository that has no guard raises
:class:`~krossdb.core.exceptions.UnsupportedOperationError` instead of silently
ignoring it.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable, Mapping, Sequence
from enum import StrEnum
from typing import Any, Generic, Protocol, TypeAlias, TypeVar, cast

from pydantic import BaseModel, ConfigDict, Field

TModel = TypeVar("TModel", bound=BaseModel)
TId = TypeVar("TId")


class SortSpec(BaseModel):
    """One field to sort by; repositories combine a list of these for multi-key sort."""

    model_config = ConfigDict(frozen=True)

    field: str
    descending: bool = False


class Operator(StrEnum):
    """Comparison operators a :class:`FieldFilter` can express.

    Adapters translate each member to their own query language; a backend
    that cannot express a given operator raises ``UnsupportedOperationError``
    rather than silently degrading to a different comparison.
    """

    EQ = "eq"
    NE = "ne"
    GT = "gt"
    GTE = "gte"
    LT = "lt"
    LTE = "lte"
    IN = "in_"
    NOT_IN = "not_in"
    CONTAINS = "contains"
    IS_NULL = "is_null"


class FieldFilter(BaseModel):
    """One ``field OP value`` comparison; a :class:`Specification` ANDs a sequence of these."""

    model_config = ConfigDict(frozen=True)

    field: str
    operator: Operator = Operator.EQ
    value: Any = None


Specification: TypeAlias = Sequence[FieldFilter]
"""An implicit AND of :class:`FieldFilter`; the richer alternative to a plain equality mapping."""


def _validate_page_args(limit: int, offset: int) -> None:
    """Reject pagination arguments every backend would otherwise interpret differently.

    (MongoDB treats ``limit(0)`` as "no limit", SQL rejects a negative
    ``OFFSET``, and so on.)
    """

    if limit <= 0:
        raise ValueError("limit must be positive")
    if offset < 0:
        raise ValueError("offset must not be negative")


def _normalize_criteria(criteria: Mapping[str, Any] | Specification | None) -> list[FieldFilter]:
    """Turn either accepted ``criteria`` shape into a uniform list adapters can translate.

    A plain mapping is sugar for a list of ``eq`` filters, kept for backward compatibility
    with callers written before :class:`Specification` existed.
    """

    if criteria is None:
        return []
    if isinstance(criteria, Mapping):
        return [
            FieldFilter(field=key, operator=Operator.EQ, value=value)
            for key, value in criteria.items()
        ]
    return list(criteria)


def _matches_field_filter(entity: Any, filt: FieldFilter) -> bool:
    """Evaluate one :class:`FieldFilter` against an already-fetched entity in Python.

    Used where a backend already fetched the row/point/document by id and a
    caller (currently :class:`~krossdb.multitenancy.context.TenantScopedRepository`
    via the vector adapter) needs to confirm client-side whether it also
    satisfies additional criteria, rather than re-querying the backend.
    """

    actual = getattr(entity, filt.field, None)
    operator = filt.operator
    value = filt.value
    if operator is Operator.EQ:
        return bool(actual == value)
    if operator is Operator.NE:
        return bool(actual != value)
    if operator is Operator.GT:
        return actual is not None and actual > value
    if operator is Operator.GTE:
        return actual is not None and actual >= value
    if operator is Operator.LT:
        return actual is not None and actual < value
    if operator is Operator.LTE:
        return actual is not None and actual <= value
    if operator is Operator.IN:
        return actual in value
    if operator is Operator.NOT_IN:
        return actual not in value
    if operator is Operator.CONTAINS:
        return actual is not None and str(value) in str(actual)
    if operator is Operator.IS_NULL:
        # Only an explicit False means "is not null"; FieldFilter.value
        # defaults to None, which must still mean "is null".
        return (actual is None) is (value is not False)
    from krossdb.core.exceptions import UnsupportedOperationError

    raise UnsupportedOperationError(f"Operator {operator!r} is not supported by _matches_criteria")


def _matches_criteria(entity: Any, criteria: Mapping[str, Any] | Specification | None) -> bool:
    """True if ``entity`` satisfies every filter in ``criteria`` (an implicit AND)."""

    return all(_matches_field_filter(entity, filt) for filt in _normalize_criteria(criteria))


class Page(BaseModel, Generic[TModel]):
    """A page of results plus enough metadata to fetch the next one."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    items: list[TModel]
    total: int | None = Field(
        default=None, description="Total matches, if the backend computed it cheaply"
    )
    limit: int
    offset: int

    @property
    def has_more(self) -> bool:
        return self.total is not None and self.offset + len(self.items) < self.total


class BulkResult(BaseModel, Generic[TModel]):
    """Outcome of a bulk operation, supporting partial success."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    succeeded: list[TModel] = Field(default_factory=list)
    failed: dict[int, str] = Field(default_factory=dict, description="index -> error message")

    @property
    def success_count(self) -> int:
        return len(self.succeeded)

    @property
    def failure_count(self) -> int:
        return len(self.failed)

    @property
    def all_succeeded(self) -> bool:
        return not self.failed


_ResultT = TypeVar("_ResultT", bound=BaseModel)


class IdempotencyGuard(Protocol):
    """Runs an operation at most once per idempotency key.

    Implemented by :class:`~krossdb.core.idempotency.IdempotencyManager` (cache)
    and :class:`~krossdb.uow.idempotency.SQLAlchemyIdempotencyStore` (database
    table, inside a Unit of Work).
    """

    async def run(
        self,
        idempotency_key: str,
        request_payload: Any,
        operation: Callable[[], Awaitable[_ResultT]],
        model: type[_ResultT],
    ) -> _ResultT: ...


class AbstractRepository(ABC, Generic[TModel, TId]):
    """CRUD + bulk + query contract implemented once per (model, backend) pair."""

    model: type[TModel]
    #: Enforces ``idempotency_key`` on ``create``/``bulk_create``; ``None`` means
    #: keys are rejected rather than ignored.
    idempotency: IdempotencyGuard | None = None

    async def _create_once(
        self,
        entity: TModel,
        idempotency_key: str | None,
        insert: Callable[[TModel], Awaitable[TModel]],
    ) -> TModel:
        """Run ``insert(entity)``, through :attr:`idempotency` when a key is given."""

        return await self._run_idempotent(
            idempotency_key,
            "create",
            lambda: self._entity_fingerprint(entity),
            lambda: insert(entity),
            self.model,
        )

    async def _bulk_create_once(
        self,
        entities: Sequence[TModel],
        idempotency_key: str | None,
        insert: Callable[[Sequence[TModel]], Awaitable[BulkResult[TModel]]],
    ) -> BulkResult[TModel]:
        """Run ``insert(entities)``, through :attr:`idempotency` when a key is given."""

        return await self._run_idempotent(
            idempotency_key,
            "bulk_create",
            lambda: [self._entity_fingerprint(entity) for entity in entities],
            lambda: insert(entities),
            self._bulk_result_model(),
        )

    async def _run_idempotent(
        self,
        idempotency_key: str | None,
        operation_name: str,
        payload: Callable[[], Any],
        operation: Callable[[], Awaitable[_ResultT]],
        result_model: type[_ResultT],
    ) -> _ResultT:
        """Run ``operation`` directly, or through :attr:`idempotency` when a key is given.

        ``payload`` is only built when a key is given, so keyless calls never pay
        for (or fail on) fingerprinting.
        """

        if idempotency_key is None:
            return await operation()
        if self.idempotency is None:
            from krossdb.core.exceptions import UnsupportedOperationError

            raise UnsupportedOperationError(
                f"{type(self).__name__}.{operation_name}() got an idempotency_key, but the "
                "repository has no idempotency guard; pass idempotency=IdempotencyManager(...) "
                "or SQLAlchemyIdempotencyStore(...) when creating it",
                context={"operation": operation_name},
            )
        request = {
            "repository": type(self).__name__,
            "resource": self._idempotency_resource(),
            "model": self.model.__name__,
            "operation": operation_name,
            "payload": payload(),
        }
        return await self.idempotency.run(idempotency_key, request, operation, result_model)

    def _idempotency_resource(self) -> str:
        """Where writes go (connection + table/collection), so a key reused on another target conflicts."""

        return type(self).__name__

    def _entity_fingerprint(self, entity: TModel) -> dict[str, Any]:
        """The fields the caller actually set, so auto-generated ids/timestamps don't break replays.

        Python mode: binary fields stay ``bytes`` (the guards serialize with ``default=str``)
        instead of failing a UTF-8 decode.
        """

        return entity.model_dump(mode="python", exclude_unset=True)

    def _bulk_result_model(self) -> type[BulkResult[TModel]]:
        return cast("type[BulkResult[TModel]]", cast(Any, BulkResult)[self.model])

    # -- single-item CRUD ----------------------------------------------------

    @abstractmethod
    async def get_by_id(self, id_: TId) -> TModel | None:
        """Return the entity, or ``None`` if it does not exist (never raises for a miss)."""

    async def get_by_id_or_raise(self, id_: TId) -> TModel:
        entity = await self.get_by_id(id_)
        if entity is None:
            from krossdb.core.exceptions import RecordNotFoundError

            raise RecordNotFoundError(self.model.__name__, id_)
        return entity

    @abstractmethod
    async def create(self, entity: TModel, *, idempotency_key: str | None = None) -> TModel:
        """Persist a new entity, returning it with any backend-assigned fields populated."""

    @abstractmethod
    async def update(
        self,
        id_: TId,
        changes: Mapping[str, Any],
        *,
        extra_criteria: Specification | None = None,
    ) -> TModel:
        """Apply a partial update and return the resulting entity.

        ``extra_criteria`` is ANDed with the id match *at the query level*
        (not as a separate check-then-act read), so a row that doesn't
        satisfy it is treated exactly like a missing row: the update is a
        no-op and ``RecordNotFoundError`` is raised. This is what lets
        :class:`~krossdb.multitenancy.context.TenantScopedRepository` scope
        writes to the active tenant atomically instead of racing a prior
        ownership read against this call.
        """

    @abstractmethod
    async def delete(self, id_: TId, *, extra_criteria: Specification | None = None) -> bool:
        """Delete by id; returns ``True`` if a record was actually removed.

        See :meth:`update` for what ``extra_criteria`` does and why.
        """

    # -- querying -------------------------------------------------------------

    @abstractmethod
    async def find(
        self,
        criteria: Mapping[str, Any] | Specification | None = None,
        *,
        limit: int = 50,
        offset: int = 0,
        sort: Sequence[SortSpec] | None = None,
    ) -> Page[TModel]:
        """Query by a plain equality mapping or a richer :class:`Specification` of filters."""

    @abstractmethod
    async def count(self, criteria: Mapping[str, Any] | Specification | None = None) -> int: ...

    async def exists(self, criteria: Mapping[str, Any] | Specification | None = None) -> bool:
        return await self.count(criteria) > 0

    # -- bulk operations --------------------------------------------------------

    @abstractmethod
    async def bulk_create(
        self, entities: Sequence[TModel], *, idempotency_key: str | None = None
    ) -> BulkResult[TModel]: ...

    @abstractmethod
    async def bulk_update(
        self,
        updates: Mapping[TId, Mapping[str, Any]],
        *,
        extra_criteria: Specification | None = None,
    ) -> BulkResult[TModel]:
        """Apply each update; an id not satisfying ``extra_criteria`` is a per-item failure."""

    @abstractmethod
    async def bulk_delete(
        self, ids: Sequence[TId], *, extra_criteria: Specification | None = None
    ) -> int:
        """Returns the number of records actually deleted (only those matching ``extra_criteria``)."""


__all__ = [
    "AbstractRepository",
    "BulkResult",
    "FieldFilter",
    "IdempotencyGuard",
    "Operator",
    "Page",
    "Specification",
    "SortSpec",
    "TId",
    "TModel",
]
