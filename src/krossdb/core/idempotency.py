"""Generic idempotency-key enforcement, backed by any :class:`AbstractCache`.

Wraps a mutating operation so replaying the same idempotency key returns the
original result instead of re-executing the operation, and raises
:class:`IdempotencyConflictError` if the same key is replayed with a
different request payload (catching client bugs where a key is reused for
unrelated requests).
"""

from __future__ import annotations

import asyncio
import hashlib
import json
from collections.abc import Awaitable, Callable
from typing import Any, TypeVar
from weakref import WeakValueDictionary

from pydantic import BaseModel

from krossdb.core.context import get_tenant_id
from krossdb.core.exceptions import IdempotencyConflictError
from krossdb.interfaces.cache import AbstractCache

T = TypeVar("T", bound=BaseModel)


def _fingerprint(payload: Any) -> str:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class IdempotencyManager:
    """Coordinates idempotency-key replay detection for any repository/adapter."""

    def __init__(self, cache: AbstractCache, *, ttl_seconds: int = 86_400, namespace: str = "idem") -> None:
        if ttl_seconds <= 0:
            raise ValueError("ttl_seconds must be positive")
        if not namespace:
            raise ValueError("namespace must not be empty")
        self._cache = cache
        self._ttl_seconds = ttl_seconds
        self._namespace = namespace
        # In-process coordination only; not a distributed lock.
        self._locks: WeakValueDictionary[str, asyncio.Lock] = WeakValueDictionary()

    def _cache_key(self, idempotency_key: str) -> str:
        # Keys are chosen by clients, so two tenants can send the same one. Under
        # an active tenant context the record is kept per tenant: otherwise tenant
        # B replaying tenant A's key (and payload) would get A's stored result.
        tenant = get_tenant_id()
        if tenant is None:
            return f"{self._namespace}:{idempotency_key}"
        return f"{self._namespace}:t:{len(tenant)}:{tenant}:{idempotency_key}"

    async def run(
        self,
        idempotency_key: str,
        request_payload: Any,
        operation: Callable[[], Awaitable[T]],
        model: type[T],
    ) -> T:
        """Run ``operation`` at most once per ``idempotency_key``.

        On replay with the same ``request_payload``, returns the cached
        result without calling ``operation`` again. On replay with a
        *different* payload, raises :class:`IdempotencyConflictError`.
        """

        if not idempotency_key:
            raise ValueError("idempotency_key must not be empty")
        cache_key = self._cache_key(idempotency_key)
        fingerprint = _fingerprint(request_payload)

        # Serialize competing calls within this manager instance. Distributed
        # workers still require a shared atomic store/lock.
        lock = self._locks.get(cache_key)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[cache_key] = lock
        async with lock:
            cached = await self._cache.get(cache_key)
            if cached is not None:
                record = json.loads(cached)
                if record["fingerprint"] != fingerprint:
                    raise IdempotencyConflictError(
                        f"Idempotency key {idempotency_key!r} was replayed with a different payload",
                        context={"idempotency_key": idempotency_key},
                    )
                return model.model_validate_json(record["result"])

            result = await operation()
            envelope = json.dumps({"fingerprint": fingerprint, "result": result.model_dump_json()})
            await self._cache.set(cache_key, envelope.encode("utf-8"), ttl_seconds=self._ttl_seconds)
            return result


__all__ = ["IdempotencyManager"]
