"""Read the "section list" schema format used by Amandex's ``db_config.json``.

That format is a JSON list of single-key sections::

    [
      {"tables":    [{"name": "users", "columns": [
                        {"name": "id", "type": "UUID", "required": true, "primarykey": true},
                        {"name": "email", "type": "VARCHAR(255)", "required": true},
                        {"name": "active", "type": "BOOLEAN DEFAULT FALSE"}]}]},
      {"fk":        [{"PK": {"table": "users", "column": "id"},
                      "FK": {"table": "orders", "column": "user_id"}}]},
      {"unique":    [{"table": "users", "columns": ["email"]}]},
      {"indexes":   [{"table": "orders", "columns": ["user_id"]}]},
      {"functions": [{"name": "touch", "returns": "TRIGGER", "language": "PLPGSQL",
                      "tables": ["orders"], "body": "BEGIN ... END;"}]},
      {"triggers":  [{"name": "trg_touch", "table": "orders", "timing": "BEFORE",
                      "event": "UPDATE", "function": "touch"}]}
    ]

Column types are SQL type strings (``VARCHAR(255)``, ``NUMERIC(12,2)``,
``INTEGER DEFAULT 0``, ...). :func:`parse_section_list` turns the tables,
foreign keys, unique constraints and indexes into a portable
:class:`~krossdb.schema.config.SchemaConfig`, using the same constraint names
(``fk_*``, ``uq_*``, ``ix_*``, cut to 63 characters like PostgreSQL does), so a
database created by the original runner compares cleanly with ``schema plan``.
Functions and triggers are PostgreSQL-only and come back as SQL statements in
:attr:`SectionSchema.routines`.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

from krossdb.core.exceptions import ConfigurationError
from krossdb.schema.config import SchemaConfig

PG_MAX_IDENTIFIER_LENGTH = 63

_SECTIONS = ("tables", "fk", "unique", "indexes", "functions", "triggers")
_TYPE = re.compile(
    r"^\s*(?P<base>[A-Za-z ]+?)\s*(?:\(\s*(?P<args>[\d\s,]+)\s*\))?"
    r"(?:\s+DEFAULT\s+(?P<default>.+?))?\s*$",
    re.IGNORECASE,
)
_SIMPLE_TYPES: dict[str, dict[str, Any]] = {
    "UUID": {"type": "uuid"},
    "TEXT": {"type": "text"},
    "INTEGER": {"type": "integer"},
    "INT": {"type": "integer"},
    "BIGINT": {"type": "bigint"},
    "BOOLEAN": {"type": "boolean"},
    "BOOL": {"type": "boolean"},
    "DATE": {"type": "date"},
    "TIMESTAMPTZ": {"type": "datetime"},
    "TIMESTAMP WITH TIME ZONE": {"type": "datetime"},
    "TIMESTAMP": {"type": "datetime", "timezone": False},
    "TIMESTAMP WITHOUT TIME ZONE": {"type": "datetime", "timezone": False},
    "JSON": {"type": "json"},
    "JSONB": {"type": "jsonb"},
    "BYTEA": {"type": "binary"},
    "REAL": {"type": "float"},
    "DOUBLE PRECISION": {"type": "float"},
    "FLOAT": {"type": "float"},
}


def _pg_name(name: str) -> str:
    return name.lower()[:PG_MAX_IDENTIFIER_LENGTH]


def _quote(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


class _Column(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1)
    type: str = Field(min_length=1)
    required: bool = False
    primarykey: bool = False


class _Table(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1)
    columns: list[_Column] = Field(min_length=1)


class _Ref(BaseModel):
    model_config = ConfigDict(extra="forbid")

    table: str = Field(min_length=1)
    column: str = Field(min_length=1)


class _ForeignKey(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    pk: _Ref = Field(alias="PK")
    fk: _Ref = Field(alias="FK")


class _Columns(BaseModel):
    model_config = ConfigDict(extra="forbid")

    table: str = Field(min_length=1)
    columns: list[str] = Field(min_length=1)


class _Function(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1)
    returns: str
    language: str
    tables: list[str] = Field(default_factory=list)
    body: str = Field(min_length=1)

    @field_validator("returns", "language")
    @classmethod
    def _upper(cls, value: str) -> str:
        return value.strip().upper()

    @field_validator("returns")
    @classmethod
    def _returns(cls, value: str) -> str:
        if value not in {"TRIGGER", "VOID"}:
            raise ValueError("returns must be TRIGGER or VOID")
        return value

    @field_validator("language")
    @classmethod
    def _language(cls, value: str) -> str:
        if value not in {"PLPGSQL", "SQL"}:
            raise ValueError("language must be PLPGSQL or SQL")
        return value


class _Trigger(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1)
    table: str = Field(min_length=1)
    timing: str
    event: str
    function: str = Field(min_length=1)
    column: str | None = None
    condition: str | None = None

    @field_validator("timing", "event")
    @classmethod
    def _upper(cls, value: str) -> str:
        return " ".join(value.split()).upper()

    @field_validator("timing")
    @classmethod
    def _timing(cls, value: str) -> str:
        if value not in {"BEFORE", "AFTER", "INSTEAD OF"}:
            raise ValueError("timing must be BEFORE, AFTER or INSTEAD OF")
        return value

    @field_validator("event")
    @classmethod
    def _event(cls, value: str) -> str:
        if value not in {"INSERT", "UPDATE", "DELETE"}:
            raise ValueError("event must be INSERT, UPDATE or DELETE")
        return value


@dataclass(frozen=True)
class SectionSchema:
    """A parsed section-list file: the portable schema plus PostgreSQL routines."""

    schema: SchemaConfig
    routines: tuple[str, ...] = field(default=())


def _column_spec(column: _Column, table: str) -> dict[str, Any]:
    match = _TYPE.match(column.type)
    if match is None:
        raise ValueError(f"{table}.{column.name}: unsupported type {column.type!r}")
    base = " ".join(match.group("base").split()).upper()
    args = [int(a) for a in (match.group("args") or "").replace(" ", "").split(",") if a]
    spec: dict[str, Any] = {"name": column.name}
    if base in {"VARCHAR", "CHARACTER VARYING", "CHAR", "CHARACTER"}:
        spec.update(type="string", length=args[0] if args else None)
    elif base in {"NUMERIC", "DECIMAL"}:
        spec["type"] = "numeric"
        if args:
            spec["precision"] = args[0]
        if len(args) > 1:
            spec["scale"] = args[1]
    elif base in _SIMPLE_TYPES and not args:
        spec.update(_SIMPLE_TYPES[base])
    else:
        raise ValueError(f"{table}.{column.name}: unsupported type {column.type!r}")
    default = match.group("default")
    if default is not None:
        spec["default"] = _default_value(default.strip(), spec["type"])
    if column.required:
        spec["required"] = True
    if column.primarykey:
        spec["primary_key"] = True
    return {k: v for k, v in spec.items() if v is not None}


def _default_value(raw: str, column_type: str) -> str | int | float | bool:
    upper = raw.upper()
    if upper in {"TRUE", "FALSE"}:
        return upper == "TRUE"
    if upper in {"NOW()", "CURRENT_TIMESTAMP"} and column_type == "datetime":
        return "now"
    if re.fullmatch(r"-?\d+", raw):
        return int(raw)
    if re.fullmatch(r"-?\d+\.\d+", raw):
        return raw  # kept as text: a float would round NUMERIC(22,2) defaults
    if len(raw) >= 2 and raw[0] == raw[-1] == "'":
        return raw[1:-1].replace("''", "'")
    raise ValueError(f"unsupported DEFAULT {raw!r} (use a number, TRUE/FALSE, a 'string' or NOW())")


def _function_sql(function: _Function) -> str:
    # $krossdb$ instead of $$ so a body that itself contains $$ still parses.
    return (
        f"CREATE OR REPLACE FUNCTION {_quote(function.name)}() RETURNS {function.returns} "
        f"LANGUAGE {function.language.lower()} AS $krossdb$\n{function.body}\n$krossdb$"
    )


def _trigger_sql(trigger: _Trigger) -> tuple[str, str]:
    when = ""
    if trigger.condition is not None:
        if trigger.condition.upper() != "NULL_TO_VALUE" or not trigger.column:
            raise ValueError(
                f"trigger {trigger.name}: only condition NULL_TO_VALUE with a column is supported"
            )
        col = _quote(trigger.column)
        when = f" WHEN (OLD.{col} IS NULL AND NEW.{col} IS NOT NULL)"
    # DROP + CREATE (in the caller's transaction) instead of "skip if it exists",
    # so a changed timing/event/function in the file is actually applied.
    return (
        f"DROP TRIGGER IF EXISTS {_quote(trigger.name)} ON {_quote(trigger.table)}",
        f"CREATE TRIGGER {_quote(trigger.name)} {trigger.timing} {trigger.event} "
        f"ON {_quote(trigger.table)} FOR EACH ROW{when} "
        f"EXECUTE FUNCTION {_quote(trigger.function)}()",
    )


def parse_section_list(raw: Any) -> SectionSchema:
    """Convert a parsed section-list document; raises :class:`ConfigurationError` if invalid."""

    try:
        return _parse(raw)
    except ConfigurationError:
        raise
    except Exception as exc:
        raise ConfigurationError(f"invalid section-list schema: {exc}", cause=exc) from exc


def _parse(raw: Any) -> SectionSchema:
    if not isinstance(raw, list):
        raise ValueError("a section-list schema is a JSON list of sections")
    sections: dict[str, list[Any]] = {}
    for item in raw:
        if not isinstance(item, dict) or len(item) != 1:
            raise ValueError("each section must be an object with exactly one key")
        (key, value), = item.items()
        if key not in _SECTIONS:
            raise ValueError(f"unknown section {key!r}; expected one of {list(_SECTIONS)}")
        if key in sections:
            raise ValueError(f"section {key!r} appears twice")
        if not isinstance(value, list):
            raise ValueError(f"section {key!r} must be a list")
        sections[key] = value

    tables = [_Table.model_validate(t) for t in sections.get("tables", [])]
    specs: dict[str, dict[str, Any]] = {}
    for table in tables:
        if table.name in specs:
            raise ValueError(f"table {table.name!r} is defined twice")
        specs[table.name] = {
            "name": table.name,
            "columns": [_column_spec(c, table.name) for c in table.columns],
        }

    def table_spec(name: str, what: str) -> dict[str, Any]:
        if name not in specs:
            raise ValueError(f"{what} refers to unknown table {name!r}")
        return specs[name]

    for raw_fk in sections.get("fk", []):
        fk = _ForeignKey.model_validate(raw_fk)
        table_spec(fk.fk.table, "foreign key").setdefault("foreign_keys", []).append({
            "name": _pg_name(f"fk_{fk.fk.table}_{fk.fk.column}_{fk.pk.table}_{fk.pk.column}"),
            "columns": [fk.fk.column],
            "ref_table": fk.pk.table,
            "ref_columns": [fk.pk.column],
        })
    for raw_unique in sections.get("unique", []):
        unique = _Columns.model_validate(raw_unique)
        table_spec(unique.table, "unique constraint").setdefault("unique_constraints", []).append({
            "name": _pg_name(f"uq_{unique.table}_{'_'.join(unique.columns)}"),
            "columns": unique.columns,
        })
    for raw_index in sections.get("indexes", []):
        index = _Columns.model_validate(raw_index)
        table_spec(index.table, "index").setdefault("indexes", []).append({
            "name": _pg_name(f"ix_{index.table}_{'_'.join(index.columns)}"),
            "columns": index.columns,
        })

    routines: list[str] = []
    functions = {f.name: f for f in (_Function.model_validate(x) for x in sections.get("functions", []))}
    for function in functions.values():
        for name in function.tables:
            table_spec(name, f"function {function.name}")
        routines.append(_function_sql(function))
    for raw_trigger in sections.get("triggers", []):
        trigger = _Trigger.model_validate(raw_trigger)
        table_spec(trigger.table, f"trigger {trigger.name}")
        if trigger.function not in functions:
            raise ValueError(f"trigger {trigger.name} uses unknown function {trigger.function!r}")
        routines.extend(_trigger_sql(trigger))

    return SectionSchema(SchemaConfig.model_validate({"tables": list(specs.values())}), tuple(routines))


__all__ = ["SectionSchema", "parse_section_list"]
