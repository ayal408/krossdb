"""Central translation layer from driver-specific exceptions to :mod:`krossdb` ones.

Each adapter registers its driver's exception types against a small set of
semantic buckets (connection, integrity, timeout, ...). This keeps driver
imports optional (import errors are swallowed) and keeps the mapping logic in
one auditable place instead of scattered ``try/except`` blocks per adapter.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from contextlib import contextmanager
from typing import Any

from krossdb.core import exceptions as exc

# A mapper takes the raw driver exception and returns the constructed
# KrossDBError, or None if it doesn't recognize the exception (falls through
# to the next registered mapper / the generic fallback).
_MapperFn = Callable[[BaseException], "exc.KrossDBError | None"]

_registry: list[tuple[str, _MapperFn]] = []

# Lines that carry the values sent with a statement (SQLAlchemy's "[parameters: ...]",
# PostgreSQL's "DETAIL: Key (email)=(...) already exists."). They must not reach
# exception messages, which end up in logs and sometimes in API responses.
_MONGO_FULL_ERROR = re.compile(r",\s*full error:.*", re.DOTALL)
_MONGO_DUP_KEY = re.compile(r"dup key: \{.*")
_VALUE_LINE_PREFIXES = ("[parameters:", "[SQL parameters", "DETAIL:")


def _safe_message(error: BaseException) -> str:
    """``str(error)`` without bound parameter values or row data."""

    orig = getattr(error, "orig", None)
    # SQLAlchemy StatementError: the driver's own message, not the wrapper that
    # appends the SQL and its parameters.
    text = str(orig) if orig is not None and hasattr(error, "statement") else str(error)
    lines = [
        line
        for line in text.splitlines()
        if not line.lstrip().startswith(_VALUE_LINE_PREFIXES)
        and not line.lstrip().startswith("[SQL:")
    ]
    text = "\n".join(lines)
    # pymongo DuplicateKeyError: "... dup key: { email: \"a@b\" }, full error: {...}"
    text = _MONGO_FULL_ERROR.sub("", text)
    text = _MONGO_DUP_KEY.sub("dup key: { <redacted> }", text)
    return text.strip() or type(error).__name__


def register_mapper(name: str, mapper: _MapperFn) -> None:
    """Register a mapper function under ``name`` (idempotent by name)."""

    _registry[:] = [(n, m) for n, m in _registry if n != name]
    _registry.append((name, mapper))


def _map_exception(error: BaseException, *, context: dict[str, Any] | None = None) -> exc.KrossDBError:
    for _, mapper in _registry:
        try:
            mapped = mapper(error)
        except Exception:  # a buggy mapper must never break error handling
            continue
        if mapped is not None:
            mapped.context.update(context or {})
            mapped.cause = mapped.cause or error
            return mapped

    fallback = exc.QueryError(_safe_message(error), cause=error, context=context)
    return fallback


@contextmanager
def translate_exceptions(**context: Any) -> Any:
    """Context manager that translates any raised driver exception in-place.

    Usage::

        with translate_exceptions(adapter="postgres", op="insert"):
            await conn.execute(stmt)
    """

    try:
        yield
    except exc.KrossDBError:
        raise
    except Exception as raw_error:
        raise _map_exception(raw_error, context=context) from raw_error


def translate_sync(fn_error: BaseException, **context: Any) -> exc.KrossDBError:
    """Non-context-manager helper for translating an already-caught exception."""

    return _map_exception(fn_error, context=context)


# --------------------------------------------------------------------------
# Built-in mapper: stdlib / generic transport errors that every adapter can hit
# --------------------------------------------------------------------------


def _generic_mapper(error: BaseException) -> exc.KrossDBError | None:
    if isinstance(error, TimeoutError):
        return exc.TimeoutError_(str(error) or "operation timed out")
    if isinstance(error, ConnectionError):
        return exc.ConnectionError_(str(error) or "connection failed")
    return None


register_mapper("generic", _generic_mapper)


# --------------------------------------------------------------------------
# Optional driver-specific mappers. Each is registered only if the driver is
# installed, so krossdb's core has zero hard dependency on any DB driver.
# --------------------------------------------------------------------------


def _register_asyncpg_mapper() -> None:
    try:
        import asyncpg
    except ImportError:
        return

    def mapper(error: BaseException) -> exc.KrossDBError | None:
        if isinstance(error, asyncpg.UniqueViolationError):
            return exc.DuplicateRecordError(_safe_message(error))
        if isinstance(error, asyncpg.ForeignKeyViolationError | asyncpg.CheckViolationError):
            return exc.IntegrityViolationError(_safe_message(error))
        if isinstance(error, asyncpg.QueryCanceledError | asyncpg.LockNotAvailableError):
            return exc.QueryTimeoutError(_safe_message(error))
        if isinstance(error, asyncpg.DeadlockDetectedError):
            return exc.DeadlockDetectedError(_safe_message(error))
        if isinstance(error, asyncpg.InvalidPasswordError | asyncpg.InvalidAuthorizationSpecificationError):
            return exc.AuthenticationError(_safe_message(error))
        if isinstance(error, asyncpg.TooManyConnectionsError | asyncpg.CannotConnectNowError):
            return exc.ConnectionError_(_safe_message(error))
        if isinstance(error, asyncpg.PostgresError):
            return exc.QueryError(_safe_message(error))
        return None

    register_mapper("asyncpg", mapper)


def _register_pymongo_mapper() -> None:
    try:
        import pymongo.errors as pymongo_errors
    except ImportError:
        return

    def mapper(error: BaseException) -> exc.KrossDBError | None:
        if isinstance(error, pymongo_errors.DuplicateKeyError):
            return exc.DuplicateRecordError(_safe_message(error))
        if isinstance(error, pymongo_errors.ServerSelectionTimeoutError | pymongo_errors.NetworkTimeout):
            return exc.ConnectionTimeoutError(_safe_message(error))
        if isinstance(error, pymongo_errors.ConnectionFailure):
            return exc.ConnectionError_(_safe_message(error))
        if isinstance(error, pymongo_errors.OperationFailure):
            if error.code in (13, 18):  # Unauthorized, AuthenticationFailed
                return exc.AuthenticationError(_safe_message(error))
            return exc.QueryError(_safe_message(error))
        if isinstance(error, pymongo_errors.PyMongoError):
            return exc.QueryError(_safe_message(error))
        return None

    register_mapper("pymongo", mapper)


def _register_qdrant_mapper() -> None:
    try:
        from qdrant_client.http.exceptions import ResponseHandlingException, UnexpectedResponse
    except ImportError:
        return

    def mapper(error: BaseException) -> exc.KrossDBError | None:
        if isinstance(error, UnexpectedResponse):
            status = getattr(error, "status_code", None)
            if status == 404:
                return exc.RecordNotFoundError("qdrant_point", "unknown")
            if status in (401, 403):
                return exc.AuthorizationError(_safe_message(error))
            if status == 409:
                return exc.DuplicateRecordError(_safe_message(error))
            return exc.QueryError(_safe_message(error))
        if isinstance(error, ResponseHandlingException):
            return exc.ConnectionError_(_safe_message(error))
        return None

    register_mapper("qdrant", mapper)


_TIMEOUT_SQLSTATES = frozenset({"57014", "55P03"})


def _register_sqlalchemy_mapper() -> None:
    try:
        from sqlalchemy.exc import (
            IntegrityError,
            InterfaceError,
            OperationalError,
        )
        from sqlalchemy.exc import (
            TimeoutError as SATimeoutError,
        )
    except ImportError:
        return

    def mapper(error: BaseException) -> exc.KrossDBError | None:
        if isinstance(error, IntegrityError):
            msg = _safe_message(error)
            if "unique" in msg.lower() or "duplicate" in msg.lower():
                return exc.DuplicateRecordError(msg)
            return exc.IntegrityViolationError(msg)
        # PostgreSQL query_canceled (statement_timeout) / lock_not_available
        # (lock_timeout) arrive as OperationalError but are not connection loss.
        sqlstate = getattr(getattr(error, "orig", None), "sqlstate", None) or getattr(
            getattr(error, "orig", None), "pgcode", None
        )
        if sqlstate in _TIMEOUT_SQLSTATES:
            return exc.QueryTimeoutError(_safe_message(error))
        if isinstance(error, SATimeoutError):
            return exc.ConnectionTimeoutError(_safe_message(error))
        if isinstance(error, InterfaceError | OperationalError):
            return exc.ConnectionError_(_safe_message(error))
        return None

    register_mapper("sqlalchemy", mapper)


def bootstrap_default_mappers() -> None:
    """Register every optional driver mapper that is currently importable.

    Safe to call multiple times (registration is idempotent per name); called
    automatically on package import.
    """

    _register_sqlalchemy_mapper()
    _register_asyncpg_mapper()
    _register_pymongo_mapper()
    _register_qdrant_mapper()
