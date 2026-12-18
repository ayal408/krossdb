# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.4.0] - 2026-12-18

### Security

- MongoDB: equality filters are sent as `{"$eq": value}`, and field names that
  start with `$` (or are empty) are rejected in criteria and in `update()`, so
  request JSON can no longer inject query operators such as `$ne` or `$where`.
- Qdrant: `create()`/`bulk_create()` no longer replace an existing point with
  the same id (they upserted before, which let one tenant overwrite another
  tenant's point through `TenantScopedRepository`). `create()` raises
  `DuplicateRecordError`; `bulk_create()` reports the item as failed.
- Exception messages no longer include bound SQL parameter values, PostgreSQL
  `DETAIL:` row data or MongoDB duplicate-key values. Engines are created
  with `hide_parameters=True`.
- `IdempotencyManager` and `SQLAlchemyIdempotencyStore` keep idempotency keys
  per tenant when a tenant context is active, so one tenant can't replay
  another tenant's key and read its stored result.
- Log masking also hides `dsn`/connection-string keys, credentials inside
  `scheme://user:password@host` URLs, values inside lists and nested dicts, and
  rendered exception text.

### Added

- A detailed Hebrew user guide, `docs/guide-he.md`, with a PDF version
  (`docs/krossdb-guide-he.pdf`, 9 diagrams), linked from the README.
- `krossdb schema diff` (`diff_sql()` from Python): compares the declarative
  schema with the live database and writes the SQL that `bootstrap` won't run
  by itself (column type changes with `USING` on PostgreSQL, indexes changed
  under the same name, renames via `--rename table.old=new`) as the next
  `NNNN_name.sql` for review, with a WARNING line for each statement that can
  lose data or fail on existing rows. Drops are only written with
  `--include-drops`; otherwise they are listed as comments.
- Taking over an existing database that another tool migrated (Amandex /
  NOVRO style): `krossdb schema adopt` (`MigrationRunner.adopt()` /
  `adopt_async()`) copies the versions already recorded in a legacy
  `schema_migrations` table into `krossdb_schema_migrations` without running
  them, once, after checking they are the first revisions of the manifest
  and that the recorded file names match.
- `krossdb schema bootstrap` (`bootstrap()` from Python): one startup call
  that can create the database, brings the declarative schema up to date
  (creates what is missing, skips drops that the SQL revisions own), runs
  the schema's functions and triggers, then applies pending revisions.
  `ensure_database()` creates a missing PostgreSQL database or SQLite file.
  `apply_schema(..., skip_blocked=True)` applies the safe changes only.
- `ConnectionConfig.statement_timeout_seconds`, `lock_timeout_seconds` and
  `idle_in_transaction_timeout_seconds` (PostgreSQL): set with `SET LOCAL`
  semantics at the start of every transaction. A timeout raises the new
  `QueryTimeoutError` (a `QueryError`), so it does not trip the circuit
  breaker or the connection retries.
- `SQLAlchemyAdapter.separate()`: a second transaction on its own connection
  that commits even when the surrounding Unit of Work rolls back (audit rows,
  failure logs).
- Versioned schema migrations (brought over from the unmerged 0.2.0 branch,
  PR #37, onto the current `main`): `krossdb schema plan` compares a
  declarative schema with the live database, and `krossdb schema migrate`
  applies numbered revisions in one transaction with a database lock and
  SHA-256 checksums kept in `krossdb_schema_migrations`. PostgreSQL and
  SQLite; MySQL keeps the Alembic route. See `docs/schema-migrations.md`.
- `krossdb schema migrate --manifest` also accepts a folder of
  `NNNN_name.sql` files (`load_sql_directory()` from Python), one revision
  per file.
- `load_schema_config()` also reads the section-list `db_config.json` format
  of Amandex (`tables`, `fk`, `unique`, `indexes`, `functions`, `triggers`),
  and `krossdb schema create` runs its functions and triggers on PostgreSQL
  (`load_schema_routines()` from Python).
- `allocate_next_number()` (`krossdb.uow.numbering`): per-parent running
  numbers (e.g. order line 1, 2, 3) that stay unique under concurrent
  requests, as in Amandex's `insert_with_next_number`. PostgreSQL and SQLite.
- `SQLAlchemyIdempotencyStore` (`krossdb.uow.idempotency`): idempotency keys
  stored in a database table and written in the caller's Unit of Work, so the
  replay record and the business writes commit or roll back together. A
  concurrent duplicate waits for the first request and returns its stored
  result. `SQLAlchemyAdapter.in_unit_of_work` tells whether a UoW is active.

### Fixed

- `idempotency_key` on `create()` / `bulk_create()` was accepted and ignored by
  every repository (#68). Repositories now take `idempotency=` (an
  `IdempotencyManager` or a `SQLAlchemyIdempotencyStore`): a replay with the
  same entity returns the first result without inserting again, and a replay
  with different values raises `IdempotencyConflictError`. Only the fields the
  caller set are compared, so a retry that builds a new entity (new auto id
  and timestamps) still matches. Passing a key to a repository without a guard
  now raises `UnsupportedOperationError` instead of silently doing nothing.
- LICENSE and `.gitignore` still used the old `nexusdb` name (#71).
- `Operator.IS_NULL` with no `value` (it defaults to `None`) meant "is null" on
  the relational backend but "is NOT null" on MongoDB, Qdrant and in-memory
  `_matches_criteria`. Every backend now treats only an explicit `value=False`
  as "is not null".
- `SQLAlchemyRepository.bulk_update()` now runs each item in its own SAVEPOINT,
  like `bulk_create()`. On Postgres a failed item inside a Unit of Work used to
  abort the whole transaction, so every later item and the commit failed too.
- `SQLAlchemyRepository.find()` now always orders by the primary key as a
  tie-breaker, so pages fetched with `limit`/`offset` no longer repeat or skip
  rows when no `sort` (or a non-unique one) is given.
- An unknown column in `find()`/`count()` criteria, `sort` or `update()`
  changes raises `ValidationError_` instead of a bare `KeyError` or a driver
  compile error; `update()` with empty `changes` raises `ValidationError_`.
- `SQLAlchemyRepository.update()` writes and reads back in one master session
  instead of two.
- SQLite: a Unit of Work whose first statement was `bulk_create()` or
  `bulk_update()` could not be rolled back. The driver never emits `BEGIN`
  before a `SAVEPOINT`, so `RELEASE SAVEPOINT` committed immediately.
  `SQLiteAdapter` now disables the driver's implicit transactions and emits
  `BEGIN` itself, as SQLAlchemy documents.
- `QdrantRepository.find()` returned the wrong page for any `offset` > 0: it
  passed `offset` to `scroll()`, where it means "the point id to resume from",
  not "how many points to skip". It now uses `query_points()`, whose `offset`
  skips points. `sort` was silently ignored and now works for one numeric or
  datetime field (which needs a Qdrant payload index); several sort fields
  raise `UnsupportedOperationError`.
- `MongoDBRepository.find()` and `QdrantRepository.find()` now reject
  `limit <= 0` and `offset < 0` like the relational repository (MongoDB read
  `limit=0` as "no limit"), and MongoDB orders by the id field as a
  tie-breaker for stable pagination.

- `krossdb schema create` failed on every backend with `'Session' object has no
  attribute '_run_ddl_visitor'`: it passed an ORM `Session` to
  `MetaData.create_all()` instead of its `Connection`.

### Added

- Unit tests for the `krossdb` CLI (`version`, `init`, `health`, `schema create`),
  run against file-backed SQLite.

## [0.3.0] - 2026-10-30

First release cut from `main` since 0.1.0. (0.2.0 on PyPI was published
from the `feature/generic-schema-migrations` branch and is superseded by
this release.)

### Security

- **Fixed a tenant-isolation bypass in `TenantScopedRepository`**: `update()`
  and `bulk_update()` forwarded the caller-supplied `changes` mapping to the
  inner repository verbatim, so a tenant could reassign one of its own
  records to a different `tenant_id` (or detach it from tenancy entirely) by
  including `tenant_id` in `changes` — despite every read path being
  tenant-scoped. Both methods now raise `CrossTenantAccessError` if
  `changes` attempts to set `tenant_id` to anything other than the active
  tenant. `bulk_create()` also now rejects (rather than silently
  overwriting) any entity pre-stamped with a different tenant's id, matching
  `create()`'s existing behavior.
- **Closed the remaining TOCTOU gap in `TenantScopedRepository.update()`/
  `delete()`/`bulk_update()`/`bulk_delete()`** (issue #35): these previously
  checked ownership with a separate read (`get_by_id`) before issuing the
  actual write, which — for every backend adapter — only filtered the write
  itself by `id`, never by `tenant_id`. `AbstractRepository.update()`,
  `delete()`, `bulk_update()`, and `bulk_delete()` now accept an
  `extra_criteria` keyword argument that each adapter ANDs into the mutation's
  own query at the driver level instead of a prior check: SQL gets
  `WHERE id = ? AND tenant_id = ?`; MongoDB gets `{id: ..., tenant_id: ...}`
  in the same filter document; Qdrant gets a `Filter` combining
  `HasIdCondition` with the extra field conditions as the mutation's own
  points selector. `TenantScopedRepository` now passes the active tenant as
  `extra_criteria` on every write instead of pre-checking ownership itself,
  so a record belonging to another tenant is provably never touched by a
  concurrent write, rather than merely rejected by an earlier read that could
  go stale before the write runs.
  As a side effect, `bulk_update()`/`bulk_delete()` no longer silently drop
  ids the caller doesn't own — they now surface as per-item `RecordNotFoundError`
  entries in `BulkResult.failed`, giving visibility into rejected cross-tenant
  attempts instead of a silent no-op.

### Fixed

- `DatabaseFactory.connect_all()` (and therefore `async with DatabaseFactory(...)`)
  no longer leaks connections when one adapter fails to connect: the failed
  adapter's partially created resources and every adapter connected before it
  are now disconnected before the error propagates.
- Errors raised while committing a standalone (non-UoW) relational call are
  now translated to `KrossDBError` subclasses like every other driver error,
  instead of escaping as raw SQLAlchemy/driver exceptions.
- A half-open circuit breaker no longer stays stuck at its probe limit when a
  probe call is cancelled.
- The test suite no longer aborts at startup under pytest-asyncio 1.x, which
  warns when `asyncio_default_fixture_loop_scope` is unset (turned into an
  error by `filterwarnings = ["error"]`); the scope is now set to `function`.

### Changed

- **Circuit breakers and retries now protect queries, not just connection
  setup.** Every adapter's `acquire()` runs under that node's circuit breaker,
  which counts only infrastructure failures (`ConnectionError_`,
  `ConnectionTimeoutError`, `TimeoutError_`): a constraint violation or a
  missing record means the database answered and never opens the circuit.
  While a breaker is open, calls fail fast with `CircuitBreakerOpenError`;
  relational reads routed to a replica whose breaker is open go to the master
  instead. Repository reads (`get_by_id`, `find`, `count`, and Qdrant's
  `search`) are retried with the connection's `RetryConfig` via the new
  `AbstractDatabaseAdapter.run_read()`; writes are never retried (a write whose
  connection drops after the server applied it would be applied twice), and
  nothing is retried inside a Unit of Work.
- `AbstractOutboxStore.fetch_unpublished()` takes a `max_attempts` keyword, and
  the ABC gains `record_failed_attempts()` and `claim()` with non-abstract
  defaults. Custom stores must accept `max_attempts` to be used with
  `OutboxRelay`, and implement `record_failed_attempts()` for it to track
  failures.
- Bumped minimum versions of all runtime and dev dependencies to their
  current releases (pydantic, SQLAlchemy, structlog, OpenTelemetry, tenacity,
  rich, anyio, the database drivers, and the pytest/mypy/ruff/pre-commit
  toolchain). Added `ignore::ResourceWarning:pymongo.*` and a targeted
  `pytest.PytestUnraisableExceptionWarning` filter to suppress a benign
  unclosed-socket warning that pymongo's lazy `pymongo.auth` import
  triggers under newer pytest, without disabling unraisable-exception
  detection for the rest of the suite.

### Tests

- Added direct unit coverage for every driver-specific mapper in
  `krossdb.core.exception_mapper` (SQLAlchemy, pymongo, qdrant-client, and
  asyncpg where the `postgres` extra is installed), plus the `ImportError`
  fallback each `_register_*_mapper()` takes when its driver isn't
  installed. Each case asserts the mapped exception type, that the message
  carries the driver's original text, and that `.cause` (and, via
  `translate_exceptions`, Python's own `__cause__` chain) points back at the
  raw driver exception. Also covers that `bootstrap_default_mappers()` is
  idempotent (no duplicate/reordered registrations on a second call) and
  that the built-in `TimeoutError`/`ConnectionError` mapping isn't shadowed
  once driver mappers are registered. Raises `exception_mapper.py` coverage
  from 67% to 100%.
- Added the missing success-path and bulk-update coverage for
  `TenantScopedRepository` (`krossdb.multitenancy.context`): an owned
  record's `update`/`delete` succeeding, `count()` being scoped to the
  active tenant, and `bulk_update()` applying changes only to ids owned by
  the active tenant while silently dropping the rest (mirroring
  `bulk_delete`'s existing cross-tenant behavior). Also adds regression
  tests for the tenant-id-reassignment fix above (single and bulk update,
  including the no-op case where `changes` redundantly repeats the current
  tenant id), the `bulk_create` foreign-pre-stamp rejection, every
  operation's `TenantContextMissingError` with no active `tenant_scope`,
  and a concurrency test proving two tenants running through the same
  repository instance via `asyncio.gather` never see each other's data.
  Raises `multitenancy/context.py` coverage from 80% to 100%.

### Added

- `krossdb.events.relay.OutboxRelay`: drains an outbox store into a publish
  callable (`run_once()` for one batch, `run()` as a polling loop with a stop
  event). Successful records are marked published; failures increment
  `attempts`, and records reaching `max_attempts` (default 10) are left in
  the store, unpublished, for inspection. Delivery is at-least-once.
- `SQLAlchemyOutboxStore` claims rows with `SELECT ... FOR UPDATE SKIP LOCKED`
  inside a per-batch transaction (`claim()`), so several relays can run
  against the same table without publishing a record twice. Verified against
  real Postgres; SQLite has no row locks and ignores the clause.
- `CircuitBreaker.guard()` (an async context manager with an optional
  `failure_types` filter) and `CircuitBreaker.allows_calls`.
- `krossdb.schema`: declarative table definitions in YAML/JSON (tables, columns,
  foreign keys, indexes) built into a real `sqlalchemy.MetaData` via
  `build_metadata`/`load_schema_config`, so the same file produces correct DDL on
  Postgres, MySQL, and SQLite. `krossdb schema create` now accepts `--schema` as an
  alternative to `--metadata`.
- Richer query filters: `Operator`, `FieldFilter`, and the `Specification` alias let
  repository `find`/`count` express comparisons beyond equality (`gt`/`lt`/`in`/
  `contains`/`is_null`/...), across the relational, document, and vector adapters and
  tenant scoping.
- Optional `migrations` extra (`pip install krossdb[migrations]`, pulled in by
  `dev` and `all`) adding real Alembic-based migration tooling on top of the
  existing one-shot `krossdb schema create`.
- `krossdb.migrations.configure()` — a helper a consuming app's own
  `alembic/env.py` calls to resolve Alembic's database URL and target
  `MetaData` from krossdb's own `krossdb.yaml` config (via the same
  `module.path:attribute_name` import convention as `schema create`) instead
  of a hardcoded `sqlalchemy.url` in `alembic.ini`. Converts the async DSN a
  krossdb `ConnectionConfig` carries (`postgresql+asyncpg://`,
  `mysql+asyncmy://`, `sqlite+aiosqlite://`) to a sync-capable one, since
  Alembic drives migrations through a sync SQLAlchemy engine.
- `krossdb schema init-migrations` CLI command: scaffolds a starter
  `alembic.ini` + `alembic/env.py` + `alembic/script.py.mako` +
  `alembic/versions/` pre-wired to `krossdb.migrations.configure()`, so
  day-to-day migration work (`alembic revision --autogenerate`, `alembic
  upgrade head`, `alembic downgrade`, `alembic history`) goes through
  Alembic's own CLI as usual.

## [0.1.0] - 2026-08-25

### Added

- Core: unified `KrossDBError` exception hierarchy with a central
  driver-error translation layer (`core/exception_mapper.py`), structlog
  logging with correlation IDs and automatic PII/secret masking,
  contextvar-based correlation/tenant context, Pydantic v2 settings.
- Interfaces: `AbstractDatabaseAdapter`, `AbstractRepository`,
  `AbstractUnitOfWork`, `AbstractCache`, domain event / outbox contracts.
- Adapters + repositories for PostgreSQL/MySQL/SQLite (async SQLAlchemy,
  with master/replica read-write splitting and weighted load balancing),
  MongoDB (Motor), and Qdrant (with similarity search).
- `DatabaseFactory` for dynamic multi-database orchestration.
- `SQLAlchemyUnitOfWork` with savepoint-based partial bulk-insert success
  and task-local session binding (safe under concurrent requests).
- Redis cache-aside implementation, generic idempotency-key manager.
- In-memory event dispatcher and transactional outbox (in-memory + SQL
  table-backed) implementations.
- Resilience: circuit breaker, exponential backoff retry.
- Transparent multi-tenancy isolation (`TenantScopedRepository`).
- Observability: OpenTelemetry metrics and tracing helpers, audit trail
  recorder.
- Typer-based CLI (`krossdb init` / `health` / `schema create`).
- 159 tests (unit with mocked adapters via pytest-mock + integration against
  real Postgres/MongoDB/Qdrant via Testcontainers), 86%+ coverage.
