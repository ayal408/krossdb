"""Pydantic models for a declarative table schema, plus a YAML/JSON loader.

The format is deliberately small — table name, columns, foreign keys, indexes — and every
field maps onto a portable SQLAlchemy construct so the same file produces correct DDL on
Postgres, MySQL, and SQLite alike.
"""

from __future__ import annotations

import json
from enum import StrEnum
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field, model_validator

from krossdb.core.exceptions import ConfigurationError


class ColumnType(StrEnum):
    """Portable column types, each mapped to a concrete SQLAlchemy type by the builder."""

    STRING = "string"
    TEXT = "text"
    INTEGER = "integer"
    BIGINT = "bigint"
    FLOAT = "float"
    NUMERIC = "numeric"
    BOOLEAN = "boolean"
    DATE = "date"
    DATETIME = "datetime"
    UUID = "uuid"
    JSON = "json"
    JSONB = "jsonb"  # JSONB on PostgreSQL, plain JSON elsewhere
    BINARY = "binary"  # BYTEA / BLOB


class ColumnSpec(BaseModel):
    """One column: name, portable type, and the constraints DDL needs to know about."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str
    type: ColumnType
    length: int | None = Field(default=None, description="For STRING columns; defaults to 255")
    precision: int | None = Field(default=None, description="For NUMERIC columns")
    scale: int | None = Field(default=None, description="For NUMERIC columns")
    timezone: bool = Field(
        default=True,
        description="For DATETIME columns: TIMESTAMP WITH TIME ZONE when true (the default)",
    )
    required: bool = Field(default=False, description="NOT NULL when true")
    primary_key: bool = False
    unique: bool = False
    default: str | int | float | bool | None = Field(
        default=None,
        description="Server-side default. The literal 'now' maps to CURRENT_TIMESTAMP "
        "for DATETIME columns; any other value is passed through as a literal server_default.",
    )


class ForeignKeySpec(BaseModel):
    """A composite-capable foreign key from this table's columns to another table's."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str | None = Field(default=None, description="Constraint name; database default if omitted")
    columns: list[str] = Field(min_length=1)
    ref_table: str
    ref_columns: list[str] = Field(min_length=1)
    on_delete: str | None = Field(default=None, description="e.g. 'CASCADE', 'SET NULL'")

    @model_validator(mode="after")
    def _matching_column_counts(self) -> ForeignKeySpec:
        if len(self.columns) != len(self.ref_columns):
            raise ValueError(
                f"foreign key on {self.columns} has {len(self.columns)} column(s) but "
                f"references {len(self.ref_columns)} column(s) on {self.ref_table!r}"
            )
        return self


class IndexSpec(BaseModel):
    """A (possibly unique) index over one or more columns of the enclosing table."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str | None = Field(default=None, description="Defaults to 'ix_<table>_<columns>'")
    columns: list[str] = Field(min_length=1)
    unique: bool = False


class UniqueSpec(BaseModel):
    """A named, composite-capable UNIQUE constraint."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str
    columns: list[str] = Field(min_length=1)


class TableSpec(BaseModel):
    """One table: its columns plus the foreign keys and indexes defined on it."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str
    columns: list[ColumnSpec] = Field(min_length=1)
    foreign_keys: list[ForeignKeySpec] = Field(default_factory=list)
    indexes: list[IndexSpec] = Field(default_factory=list)
    unique_constraints: list[UniqueSpec] = Field(default_factory=list)

    @model_validator(mode="after")
    def _validate_references(self) -> TableSpec:
        column_names = {c.name for c in self.columns}
        if len(column_names) != len(self.columns):
            raise ValueError(f"table {self.name!r} has duplicate column names")
        if not any(c.primary_key for c in self.columns):
            raise ValueError(f"table {self.name!r} has no primary_key column")
        for fk in self.foreign_keys:
            missing = set(fk.columns) - column_names
            if missing:
                raise ValueError(f"table {self.name!r}: foreign key references undefined column(s) {sorted(missing)}")
        references: list[IndexSpec | UniqueSpec] = [*self.indexes, *self.unique_constraints]
        for idx in references:
            missing = set(idx.columns) - column_names
            if missing:
                raise ValueError(f"table {self.name!r}: index references undefined column(s) {sorted(missing)}")
        return self


class SchemaConfig(BaseModel):
    """The full declarative schema: every table, in dependency-safe creation order."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    tables: list[TableSpec] = Field(min_length=1)

    @model_validator(mode="after")
    def _validate_fk_targets_exist(self) -> SchemaConfig:
        table_names = {t.name for t in self.tables}
        if len(table_names) != len(self.tables):
            raise ValueError("duplicate table names")
        by_name = {t.name: t for t in self.tables}
        for table in self.tables:
            for fk in table.foreign_keys:
                if fk.ref_table not in table_names:
                    raise ValueError(
                        f"table {table.name!r}: foreign key references unknown table {fk.ref_table!r}"
                    )
                target_columns = {c.name for c in by_name[fk.ref_table].columns}
                if set(fk.ref_columns) - target_columns:
                    raise ValueError(f"foreign key references undefined columns on {fk.ref_table!r}")
        return self


def load_schema_config(path: str | Path) -> SchemaConfig:
    """Load a :class:`SchemaConfig` from a YAML or JSON file (by extension).

    A JSON list of sections (the format of Amandex's ``db_config.json``) is
    converted too; its functions and triggers are left out here, see
    :func:`load_schema_routines`.

    Raises :class:`~krossdb.core.exceptions.ConfigurationError` for a missing file, a
    parse failure, or a schema that fails validation, so callers never need to catch
    Pydantic/YAML/JSON exceptions directly.
    """

    file_path = Path(path)
    if not file_path.exists():
        raise ConfigurationError(f"schema config not found: {file_path}")

    text = file_path.read_text(encoding="utf-8")
    try:
        if file_path.suffix.lower() in (".yaml", ".yml"):
            import yaml

            raw = yaml.safe_load(text)
        else:
            raw = json.loads(text)
    except Exception as exc:
        raise ConfigurationError(f"failed to parse schema config {file_path}: {exc}", cause=exc) from exc

    if isinstance(raw, list):
        # Amandex-style section list ([{"tables": ...}, {"fk": ...}, ...]).
        from krossdb.schema.sections import parse_section_list

        return parse_section_list(raw).schema
    try:
        return SchemaConfig.model_validate(raw)
    except Exception as exc:
        raise ConfigurationError(f"invalid schema config {file_path}: {exc}", cause=exc) from exc


def load_schema_routines(path: str | Path) -> tuple[str, ...]:
    """PostgreSQL function/trigger statements from a section-list schema file (else empty)."""

    file_path = Path(path)
    if file_path.suffix.lower() in (".yaml", ".yml") or not file_path.exists():
        return ()
    try:
        raw = json.loads(file_path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise ConfigurationError(f"failed to parse schema config {file_path}: {exc}", cause=exc) from exc
    if not isinstance(raw, list):
        return ()
    from krossdb.schema.sections import parse_section_list

    return parse_section_list(raw).routines


__all__ = [
    "ColumnSpec",
    "ColumnType",
    "ForeignKeySpec",
    "IndexSpec",
    "SchemaConfig",
    "TableSpec",
    "UniqueSpec",
    "load_schema_config",
    "load_schema_routines",
]
