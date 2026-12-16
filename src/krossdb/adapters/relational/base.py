"""SQLAlchemy-async-backed base adapter shared by Postgres/MySQL/SQLite.

Each configured node gets its own pooled :class:`AsyncEngine`. Writes always
route to the single master node; reads route to a weighted-round-robin
replica pool when replicas are configured, falling back to master otherwise
(or when the chosen replica's circuit breaker is open). Every ``acquire()``
runs under that node's circuit breaker, which counts only infrastructure
failures (lost connections, timeouts); idempotent reads issued through
:meth:`run_read` are additionally retried with backoff. The master node's
connectivity is verified eagerly on :meth:`connect` (through retry + circuit
breaker) since a missing master is a startup-time
configuration problem; replicas are verified lazily (SQLAlchemy's
``pool_pre_ping``) since a temporarily down replica shouldn't block startup.
"""

from __future__ import annotations

import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from contextvars import ContextVar, Token
from typing import TypeVar

from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import Session

from krossdb.adapters.relational.routing import LoadBalancer
from krossdb.core.config import ConnectionConfig, NodeConfig
from krossdb.core.enums import HealthStatus, RoutingRole
from krossdb.core.exception_mapper import translate_exceptions
from krossdb.core.exceptions import CircuitBreakerOpenError, ConfigurationError
from krossdb.interfaces.adapter import AbstractDatabaseAdapter, HealthCheckResult
from krossdb.resilience.circuit_breaker import INFRASTRUCTURE_FAILURES, CircuitBreaker
from krossdb.resilience.retry import with_retry

T = TypeVar("T")


class SQLAlchemyAdapter(AbstractDatabaseAdapter[AsyncSession]):
    """Base adapter for any SQLAlchemy-async-supported relational database."""

    def __init__(self, config: ConnectionConfig) -> None:
        super().__init__(config)
        self._engines: dict[str, AsyncEngine] = {}
        self._session_factories: dict[str, async_sessionmaker[AsyncSession]] = {}
        self._breakers: dict[str, CircuitBreaker] = {}
        self._replica_balancer: LoadBalancer | None = None
        self._master_key: str | None = None
        # Task-local override so a Unit of Work can pin every acquire() within
        # its transaction to one session without mutating shared adapter state
        # (a plain instance attribute would race across concurrent tasks).
        self._active_session: ContextVar[AsyncSession | None] = ContextVar(
            f"krossdb_active_session_{id(self)}", default=None
        )

    @staticmethod
    def _node_key(config_name: str, node: NodeConfig, index: int) -> str:
        return f"{config_name}:{node.role}:{index}"

    def _engine_kwargs(self, dsn: str) -> dict[str, object]:
        # SQLite in-memory databases default to StaticPool, which (unlike
        # QueuePool/AsyncAdaptedQueuePool) doesn't accept pool_size/max_overflow,
        # and pre-ping is meaningless for an in-process, non-networked database.
        if dsn.startswith("sqlite") and ":memory:" in dsn:
            return {"echo": self.config.echo, "hide_parameters": True}
        return {
            "echo": self.config.echo,
            # Keep bound values (passwords, PII) out of SQLAlchemy's error
            # messages and echo logs.
            "hide_parameters": True,
            "pool_size": self.config.pool.max_size,
            "max_overflow": self.config.pool.max_overflow,
            "pool_recycle": int(self.config.pool.pool_recycle_seconds),
            "pool_pre_ping": True,
        }

    def _session_class(self) -> type[Session]:
        """Session class for this adapter: applies the configured per-transaction settings.

        ``statement_timeout``/``lock_timeout``/``idle_in_transaction_session_timeout``
        are set with ``set_config(..., is_local => true)`` as each transaction
        begins (the same as ``SET LOCAL``), so they end with the transaction and
        never leak to the next user of a pooled connection. Unlike connection
        startup parameters, this also works behind PgBouncer and Neon's pooler.
        """
        settings = self.config.transaction_settings
        if not settings:
            return Session

        class _TimeoutSession(Session):
            pass

        def _apply(_session: Session, _transaction: object, connection: object) -> None:
            for name, value in settings.items():
                connection.execute(  # type: ignore[attr-defined]
                    text("SELECT set_config(:name, :value, true)"), {"name": name, "value": value}
                )

        event.listen(_TimeoutSession, "after_begin", _apply)
        return _TimeoutSession

    def _configure_engine(self, engine: AsyncEngine) -> None:
        """Hook for dialect-specific engine setup (event listeners etc.); no-op by default."""

    async def connect(self) -> None:
        for index, node in enumerate(self.config.nodes):
            key = self._node_key(self.config.name, node, index)
            dsn = node.dsn.get_secret_value()
            engine = create_async_engine(dsn, **self._engine_kwargs(dsn))
            self._configure_engine(engine)
            self._engines[key] = engine
            self._session_factories[key] = async_sessionmaker(
                engine, expire_on_commit=False, sync_session_class=self._session_class()
            )
            self._breakers[key] = CircuitBreaker(key, self.config.circuit_breaker)

            if node.role is RoutingRole.MASTER and self._master_key is None:
                self._master_key = key

        if self._master_key is None:
            raise ConfigurationError(f"connection {self.config.name!r} has no master node")

        replica_entries = [
            (self._node_key(self.config.name, n, i), n.weight)
            for i, n in enumerate(self.config.nodes)
            if n.role is RoutingRole.REPLICA
        ]
        if replica_entries:
            keys, weights = zip(*replica_entries, strict=True)
            self._replica_balancer = LoadBalancer(list(keys), list(weights))

        await self._verify_node(self._master_key)
        self._connected = True

    async def disconnect(self) -> None:
        for engine in self._engines.values():
            await engine.dispose()
        self._engines.clear()
        self._session_factories.clear()
        self._breakers.clear()
        self._replica_balancer = None
        self._master_key = None
        self._connected = False

    async def _ping(self, key: str) -> None:
        async def _do_ping() -> None:
            async with self._engines[key].connect() as conn:
                await conn.execute(text("SELECT 1"))

        await with_retry(_do_ping, config=self.config.retry, operation_name=f"{self.config.name}.ping[{key}]")

    async def _verify_node(self, key: str) -> None:
        breaker = self._breakers[key]

        async def _guarded() -> None:
            await self._ping(key)

        await breaker.call(_guarded)

    def _select_key(self, role: RoutingRole) -> str:
        if self._master_key is None:
            raise ConfigurationError(f"connection {self.config.name!r} is not connected")
        if role is RoutingRole.MASTER or self._replica_balancer is None:
            return self._master_key
        key = self._replica_balancer.next()
        # An open replica breaker would only fail fast; the master can serve
        # the read instead (never the other way round).
        return key if self._breakers[key].allows_calls else self._master_key

    def bind_session(self, session: AsyncSession) -> Token[AsyncSession | None]:
        """Pin every subsequent ``acquire()`` in this task to ``session`` (used by the UoW)."""

        return self._active_session.set(session)

    def unbind_session(self, token: Token[AsyncSession | None]) -> None:
        self._active_session.reset(token)

    @property
    def in_unit_of_work(self) -> bool:
        """True while this task runs inside a Unit of Work bound to this adapter."""

        return self._active_session.get() is not None

    @asynccontextmanager
    async def acquire(self, *, role: RoutingRole = RoutingRole.MASTER) -> AsyncIterator[AsyncSession]:
        """Yield a session for one repository call.

        Outside a Unit of Work, each ``acquire()`` owns its own transaction:
        it commits automatically on a clean exit and rolls back on exception,
        so standalone repository calls behave like autocommit. Inside a
        :class:`~krossdb.uow.sqlalchemy_uow.SQLAlchemyUnitOfWork`, the bound
        session is handed back unchanged and neither committed nor rolled
        back here — the UoW alone governs that transaction's lifecycle.
        """

        bound = self._active_session.get()
        if bound is not None:
            # A UoW session is always pinned to the master node.
            async with self._breakers[self._select_key(RoutingRole.MASTER)].guard(
                failure_types=INFRASTRUCTURE_FAILURES
            ):
                with translate_exceptions(adapter=str(self.config.kind), connection=self.config.name):
                    yield bound
            return

        key = self._select_key(role)
        async with self._breakers[key].guard(failure_types=INFRASTRUCTURE_FAILURES):
            session = self._session_factories[key]()
            try:
                try:
                    with translate_exceptions(adapter=str(self.config.kind), connection=self.config.name, node=key):
                        yield session
                except Exception:
                    await session.rollback()
                    raise
                else:
                    with translate_exceptions(
                        adapter=str(self.config.kind), connection=self.config.name, node=key, op="commit"
                    ):
                        await session.commit()
            finally:
                await session.close()

    @asynccontextmanager
    async def separate(self) -> AsyncIterator[AsyncSession]:
        """A master session with a transaction of its own, even inside a Unit of Work.

        Commits when the block ends and rolls back if it raises, independently
        of any surrounding Unit of Work (which keeps its own transaction and
        can still roll back). Repository calls made inside the block on this
        adapter use the separate session too; after the block, they go back to
        the surrounding Unit of Work, if any.

        Use it for work that must stick even if the caller's transaction fails
        (claiming a job, writing a heartbeat or an error record). Don't wait
        inside it for a lock that the surrounding transaction holds: the two
        are different connections, so that would wait forever.
        """
        key = self._select_key(RoutingRole.MASTER)
        async with self._breakers[key].guard(failure_types=INFRASTRUCTURE_FAILURES):
            session = self._session_factories[key]()
            token = self._active_session.set(session)
            try:
                with translate_exceptions(
                    adapter=str(self.config.kind), connection=self.config.name, node=key, op="separate"
                ):
                    async with session.begin():
                        yield session
            finally:
                self._active_session.reset(token)
                await session.close()

    async def run_read(self, fn: Callable[[], Awaitable[T]], *, operation_name: str) -> T:
        # Inside a Unit of Work a failed statement has already broken the
        # transaction; retrying on the same session can't succeed, and the
        # caller must roll back and start over anyway.
        if self._active_session.get() is not None:
            return await fn()
        return await super().run_read(fn, operation_name=operation_name)

    async def health_check(self) -> HealthCheckResult:
        start = time.monotonic()
        if self._master_key is None or self._master_key not in self._engines:
            return HealthCheckResult(status=HealthStatus.UNHEALTHY, latency_ms=0.0, detail="not connected")

        try:
            await self._verify_node(self._master_key)
        except CircuitBreakerOpenError as exc:
            return HealthCheckResult(
                status=HealthStatus.UNHEALTHY,
                latency_ms=(time.monotonic() - start) * 1000,
                detail=str(exc),
                checked_nodes=len(self._engines),
            )
        except Exception as exc:
            return HealthCheckResult(
                status=HealthStatus.UNHEALTHY,
                latency_ms=(time.monotonic() - start) * 1000,
                detail=str(exc),
                checked_nodes=len(self._engines),
            )

        replica_down = 0
        for key in list(self._engines):
            if key == self._master_key:
                continue
            try:
                async with self._engines[key].connect() as conn:
                    await conn.execute(text("SELECT 1"))
            except Exception:
                replica_down += 1

        latency_ms = (time.monotonic() - start) * 1000
        status = HealthStatus.DEGRADED if replica_down else HealthStatus.HEALTHY
        detail = f"{replica_down} replica(s) unreachable" if replica_down else ""
        return HealthCheckResult(
            status=status, latency_ms=latency_ms, detail=detail, checked_nodes=len(self._engines)
        )


__all__ = ["SQLAlchemyAdapter"]
