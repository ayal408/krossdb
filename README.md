# krossdb

[![CI](https://github.com/ayal408/krossdb/actions/workflows/ci.yml/badge.svg)](https://github.com/ayal408/krossdb/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/krossdb.svg)](https://pypi.org/project/krossdb/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue.svg)](pyproject.toml)

An enterprise-grade, multi-database Python library that provides a unified
interface and repository pattern over relational (PostgreSQL/MySQL/SQLite),
document (MongoDB), and vector (Qdrant) databases.

## Why

Most projects that touch more than one kind of database end up with
per-backend, ad-hoc data access code, inconsistent error handling, and no
shared story for retries, caching, multi-tenancy, or observability. krossdb
gives every backend the same repository/Unit-of-Work surface, the same
exception hierarchy, and the same resilience and observability behavior, so
application code depends on `krossdb`'s abstractions instead of a specific
driver.

## Architecture at a glance

```
src/krossdb/
├── core/            settings, enums, the exception hierarchy, the driver
│                     exception mapper, structlog config, correlation/tenant
│                     context (contextvars)
├── interfaces/       ABCs: AbstractDatabaseAdapter, AbstractRepository,
│                     AbstractUnitOfWork, AbstractCache, domain events/outbox
├── adapters/         concrete backends, one package per DB family
│   ├── relational/    PostgreSQL / MySQL / SQLite via async SQLAlchemy,
│   │                  with master/replica read-write splitting
│   ├── document/      MongoDB via Motor
│   └── vector/        Qdrant
├── repositories/     backend-specific AbstractRepository implementations
├── uow/               Unit of Work implementations
├── cache/             Redis-backed cache-aside implementation
├── resilience/        circuit breaker + exponential-backoff retry
├── events/             in-process dispatcher + transactional outbox
├── observability/     metrics, tracing, audit trail
├── multitenancy/      tenant isolation helpers
├── factory/            DatabaseFactory: builds/owns every configured adapter
├── models/             shared Pydantic base models (Entity, AuditRecord)
├── migrations/         optional Alembic env.py wiring (see `migrations` extra)
└── cli/                `krossdb` console script (init, health, schema, ...)
```

Every domain entity is a Pydantic v2 model; `create`/`bulk_create` take an
idempotency key, enforced by the guard you give the repository (see below);
every raised error is a `KrossDBError` subclass
(driver exceptions are translated centrally in
`core/exception_mapper.py`, never leaked to callers).

## Documentation

- [Hebrew user guide](docs/guide-he.md) (מדריך שימוש מקיף בעברית), also as a
  [PDF with diagrams](docs/krossdb-guide-he.pdf): setup, repositories,
  Unit of Work, idempotency, numbering, outbox, multi-tenancy, declarative
  schema, migrations, CLI and a minimal-usage chapter.
- [Schema migrations guide](docs/schema-migrations.md)

## Installation

```bash
pip install krossdb             # from PyPI
pip install krossdb[postgres]   # + asyncpg
pip install krossdb[all]        # everything
```

For local development (editable install from a clone):

```bash
pip install -e ".[dev]"          # core + dev/test tooling
pip install -e ".[postgres]"     # + asyncpg
pip install -e ".[all]"          # everything
```

## Quickstart

```python
from krossdb import ConnectionConfig, DatabaseFactory, DatabaseKind, Entity, NodeConfig, RoutingRole
from krossdb.repositories.relational_repository import SQLAlchemyRepository

class Widget(Entity):
    name: str
    quantity: int = 0

config = ConnectionConfig(
    name="primary",
    kind=DatabaseKind.SQLITE,
    nodes=[NodeConfig(dsn="sqlite+aiosqlite:///:memory:", role=RoutingRole.MASTER)],
)

async with DatabaseFactory([config]) as factory:
    repo = SQLAlchemyRepository(factory.get("primary"), widgets_table, Widget)
    widget = await repo.create(Widget(name="gizmo", quantity=10))
```

See [`examples/quickstart.py`](examples/quickstart.py) for a complete, runnable
version (table creation, CRUD, exception handling, and a transactional Unit
of Work) — `python examples/quickstart.py` after `pip install -e ".[sqlite]"`.

## Real-world demo

[**krossdb-demo**](https://github.com/ayal408/krossdb-demo) (LedgerFlow) is a small
multi-client bookkeeping backend built on krossdb. It shows multi-tenancy, Unit of Work,
the transactional outbox, caching, resilience, querying and declarative schema working
together, on SQLite or PostgreSQL. A guided tour is live at
https://apps-ayal408.vercel.app/krossdb.

## Declarative schema

Tables can also be described in YAML/JSON instead of SQLAlchemy Core code:

```yaml
# schema.yaml
tables:
  - name: widgets
    columns:
      - name: id
        type: uuid
        primary_key: true
      - name: name
        type: string
        required: true
        unique: true
      - name: quantity
        type: integer
        required: true
```

```bash
krossdb schema create --connection primary --schema schema.yaml --config krossdb.yaml
```

`krossdb.schema.build_metadata` turns this into a real `sqlalchemy.MetaData`, so the same
file produces correct DDL on Postgres, MySQL, and SQLite. See
[`examples/schema.yaml`](examples/schema.yaml) for a complete example with a foreign key
and an index; `--metadata module.path:attribute_name` still works as before for
code-defined `MetaData` objects — pass exactly one of `--schema` or `--metadata`.

## Resilience

Every adapter call goes through `acquire()`, which runs under a per-node
circuit breaker. Only infrastructure failures (lost connections, timeouts)
count against it, so a duplicate key never trips it. Once it opens, calls fail
fast with `CircuitBreakerOpenError` until the recovery timeout passes; reads
aimed at a replica whose breaker is open are sent to the master. Repository
reads are also retried with exponential backoff (`ConnectionConfig.retry`).
Writes are not retried, and nothing is retried inside a Unit of Work, where a
failed statement has already broken the transaction.

## Transactional outbox

Give a Unit of Work an outbox store and the domain events it registers are
written in the same transaction as the business data. `OutboxRelay` then
delivers them:

```python
from krossdb.events.outbox import SQLAlchemyOutboxStore
from krossdb.events.relay import OutboxRelay

store = SQLAlchemyOutboxStore(adapter, outbox_table)

async with SQLAlchemyUnitOfWork(adapter, outbox_store=store) as uow:
    await orders.create(order)
    uow.register_event(OrderPlaced(order_id=str(order.id)))
    await uow.commit()

async def send_to_broker(record):        # must raise if delivery fails
    await broker.publish(record.event_type, record.payload, message_id=str(record.id))

relay = OutboxRelay(store, send_to_broker, batch_size=100, max_attempts=10)
await relay.run(stop=shutdown_event)     # or relay.run_once() from a scheduler
```

Each batch is claimed with `SELECT ... FOR UPDATE SKIP LOCKED`, so you can run
several relays at once. Delivery is at-least-once, so consumers should dedupe
on `record.id`. A record that fails `max_attempts` times stays in the table,
unpublished, for you to inspect.

## Exactly-once requests (idempotency in the database)

`SQLAlchemyIdempotencyStore` stores each idempotency key in a database table,
in the same Unit of Work as the business writes, so a retried request either
replays the stored response or runs for the first time, never twice:

```python
from krossdb.uow.idempotency import SQLAlchemyIdempotencyStore

idempotency = SQLAlchemyIdempotencyStore(adapter, metadata=metadata)  # adds krossdb_idempotency

async with SQLAlchemyUnitOfWork(adapter) as uow:
    order = await idempotency.run(
        request_key, request.model_dump(), lambda: orders.create(order), Order,
        scope=f"user:{user_id}",
    )
    await uow.commit()
```

Reusing a key with a different payload raises `IdempotencyConflictError`.
A concurrent duplicate waits on the first request's row and then returns its
result; if the first request rolled back, the key is free again. The
cache-based `IdempotencyManager` is still there for non-relational stores.

Repositories can do this for you: give them the guard and pass the key.

```python
orders = SQLAlchemyRepository(adapter, orders_table, Order, idempotency=idempotency)

async with SQLAlchemyUnitOfWork(adapter) as uow:
    order = await orders.create(Order(**request.model_dump()), idempotency_key=request_key)
    await uow.commit()
```

Only the fields you set on the entity are compared, so a retry that builds a
new `Order` (new auto id and timestamps) still replays the first one. Passing
`idempotency_key` to a repository that has no guard raises
`UnsupportedOperationError`. `MongoDBRepository` and `QdrantRepository` take
the same `idempotency=` argument (use `IdempotencyManager` there).

## Running numbers per parent

`allocate_next_number()` hands out 1, 2, 3 ... per parent (order lines,
invoice numbers per year) without two concurrent requests getting the same
number. It locks until the Unit of Work ends: a PostgreSQL advisory lock per
parent, or SQLite's write lock.

```python
from krossdb.uow.numbering import allocate_next_number

async with SQLAlchemyUnitOfWork(adapter) as uow:
    line_no = await allocate_next_number(adapter, order_lines, "line_no",
                                         scope={"order_id": order.id})
    await lines.create(OrderLine(order_id=order.id, line_no=line_no))
    await uow.commit()
```

## Timeouts and a separate transaction

```python
ConnectionConfig(
    kind=DatabaseKind.POSTGRESQL, ...,
    statement_timeout_seconds=30,     # SET LOCAL statement_timeout, per transaction
    lock_timeout_seconds=5,
    idle_in_transaction_timeout_seconds=60,
)
```

A timeout raises `QueryTimeoutError`. `adapter.separate()` opens a second
transaction on its own connection; what it writes commits even if the
surrounding Unit of Work rolls back:

```python
async with SQLAlchemyUnitOfWork(adapter):
    async with adapter.separate():
        await audit.create(AuditRow(action="charge-attempt"))
    raise PaymentFailed()   # the audit row stays
```

## CLI

```bash
krossdb init                     # scaffold a starter krossdb.yaml
krossdb health                   # connect to every configured database and report status
krossdb schema create            # metadata.create_all() against a configured connection
krossdb schema init-migrations   # scaffold an Alembic project wired to krossdb.yaml
                                  # (requires `pip install krossdb[migrations]`)
krossdb schema adopt             # take over versions recorded by another tool (once)
krossdb schema bootstrap         # create db if asked, schema, routines, pending revisions
krossdb schema diff              # write SQL for type changes / renames / drops, for review
```

`schema init-migrations` scaffolds `alembic.ini` + `alembic/` pre-wired to
read the database URL and target `MetaData` from `krossdb.yaml` instead of a
hardcoded `sqlalchemy.url`; day-to-day migration work still goes through
Alembic's own CLI (`alembic revision --autogenerate`, `alembic upgrade head`,
...). See `krossdb schema init-migrations --help` and
`krossdb.migrations.configure` for details.

## Versioned schema migrations

The optional migration layer compares a declarative schema with an existing
database, previews additive changes and runs project-owned numbered revisions:

```bash
pip install "krossdb[migrations,sqlite]"
krossdb schema plan --connection primary --schema schema.yaml
krossdb schema migrate --connection primary --manifest migrations.yaml --dry-run
krossdb schema migrate --connection primary --manifest migrations.yaml
```

PostgreSQL and SQLite apply pending changes and checksum-verified history in
one locked transaction. Renames, type changes and removals require explicit
migrations. MySQL continues to use Alembic because its DDL implicitly commits.
An existing database that another tool migrated is taken over once with
`krossdb schema adopt`, then `krossdb schema bootstrap` (or `bootstrap()` at
startup) keeps it current.
See [the migration guide](docs/schema-migrations.md) for guarantees, dialect
boundaries and async usage, and [a generic manifest](examples/migrations.yaml).

## Testing

```bash
pytest -m unit                   # fast, no external services required
pytest -m integration            # spins up real Postgres/MongoDB/Qdrant
                                  # containers via Testcontainers (needs Docker)
pytest                           # everything
```

Integration tests are automatically skipped when Docker isn't reachable, so
`pytest -m unit` (or plain `pytest` in a Docker-less environment) never fails
because of them.

## License

MIT — see [LICENSE](LICENSE).
