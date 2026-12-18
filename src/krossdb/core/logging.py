"""structlog configuration: correlation-id injection + sensitive-data masking.

Call :func:`configure_logging` once at process startup. All loggers obtained
via :func:`get_logger` automatically:

  * stamp every event with the ambient correlation id and tenant id
    (see :mod:`krossdb.core.context`);
  * mask values for keys that look like secrets/PII (password, token, ssn, ...)
    and redact anything matching common PII patterns (emails, card numbers)
    found in string values, so structured logs are safe to ship to a
    third-party log sink by default.
"""

from __future__ import annotations

import logging
import re
from typing import Any, cast

import structlog
from structlog.types import EventDict, WrappedLogger

from krossdb.core.context import get_correlation_id, get_tenant_id

_SENSITIVE_KEY_PATTERN = re.compile(
    r"(password|passwd|secret|token|api[_-]?key|access[_-]?key|"
    r"private[_-]?key|ssn|social[_-]?security|credit[_-]?card|cvv|authorization|"
    r"dsn|conn(ection)?[_-]?str(ing)?|database[_-]?url|db[_-]?url|cookie)",
    re.IGNORECASE,
)

_EMAIL_PATTERN = re.compile(r"[\w.+-]+@[\w-]+\.[\w.-]+")
_CARD_PATTERN = re.compile(r"\b(?:\d[ -]*?){13,19}\b")
# scheme://user:password@host -> keep the scheme and host, hide the credentials.
_URL_CREDENTIALS_PATTERN = re.compile(r"([a-z][a-z0-9+.-]*://)[^/\s@]+@", re.IGNORECASE)

_MASK = "***REDACTED***"
_MAX_DEPTH = 10


def _mask_value(value: Any, depth: int = 0) -> Any:
    if isinstance(value, str):
        value = _URL_CREDENTIALS_PATTERN.sub(rf"\1{_MASK}@", value)
        value = _EMAIL_PATTERN.sub(_MASK, value)
        value = _CARD_PATTERN.sub(_MASK, value)
        return value
    if depth >= _MAX_DEPTH:
        return value
    if isinstance(value, dict):
        return {
            k: (_MASK if isinstance(k, str) and _SENSITIVE_KEY_PATTERN.search(k) else _mask_value(v, depth + 1))
            for k, v in value.items()
        }
    # Rebuilt as plain built-ins: a subclass (e.g. a namedtuple) may not accept
    # a single iterable in its constructor.
    if isinstance(value, list):
        return [_mask_value(v, depth + 1) for v in value]
    if isinstance(value, tuple):
        return tuple(_mask_value(v, depth + 1) for v in value)
    if isinstance(value, set | frozenset):
        return frozenset(_mask_value(v, depth + 1) for v in value)
    return value


def _mask_sensitive_data(_logger: WrappedLogger, _name: str, event_dict: EventDict) -> EventDict:
    for key, value in list(event_dict.items()):
        if _SENSITIVE_KEY_PATTERN.search(key):
            event_dict[key] = _MASK
        else:
            event_dict[key] = _mask_value(value)
    return event_dict


def _inject_context(_logger: WrappedLogger, _name: str, event_dict: EventDict) -> EventDict:
    event_dict.setdefault("correlation_id", get_correlation_id())
    tenant_id = get_tenant_id()
    if tenant_id is not None:
        event_dict.setdefault("tenant_id", tenant_id)
    return event_dict


def configure_logging(*, json_output: bool = True, level: int = logging.INFO) -> None:
    """Configure structlog + stdlib logging. Idempotent; call once at startup."""

    logging.basicConfig(format="%(message)s", level=level)

    shared_processors: list[Any] = [
        structlog.contextvars.merge_contextvars,
        _inject_context,
        structlog.processors.add_log_level,
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.StackInfoRenderer(),
        # Render tracebacks before masking, so exception text is masked too.
        structlog.processors.format_exc_info,
        _mask_sensitive_data,
    ]

    renderer: Any = (
        structlog.processors.JSONRenderer()
        if json_output
        else structlog.dev.ConsoleRenderer()
    )

    structlog.configure(
        processors=[*shared_processors, renderer],
        wrapper_class=structlog.make_filtering_bound_logger(level),
        logger_factory=structlog.PrintLoggerFactory(),
        cache_logger_on_first_use=True,
    )


def get_logger(name: str | None = None) -> structlog.typing.FilteringBoundLogger:
    return cast("structlog.typing.FilteringBoundLogger", structlog.get_logger(name))


__all__ = ["configure_logging", "get_logger"]
