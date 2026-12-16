"""The Amandex-style section-list schema format (krossdb.schema.sections)."""

from __future__ import annotations

import copy
import json
from pathlib import Path

import pytest
import yaml
from sqlalchemy import create_engine, inspect
from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateTable
from typer.testing import CliRunner

from krossdb.cli.main import app
from krossdb.core.exceptions import ConfigurationError
from krossdb.schema import (
    build_metadata,
    load_schema_config,
    load_schema_routines,
    parse_section_list,
)

pytestmark = pytest.mark.unit

EXAMPLE = Path(__file__).resolve().parents[2] / "examples" / "section-list-schema.json"


def _example() -> list:
    return json.loads(EXAMPLE.read_text(encoding="utf-8"))


def test_example_converts_types_defaults_and_constraint_names() -> None:
    parsed = parse_section_list(_example())
    tables = {t.name: t for t in parsed.schema.tables}
    orders = {c.name: c for c in tables["orders"].columns}

    assert orders["total"].type == "numeric" and (orders["total"].precision, orders["total"].scale) == (12, 2)
    assert orders["total"].default == 0
    assert orders["paid"].default is False and orders["paid"].required
    assert orders["closed_at"].type == "datetime" and orders["closed_at"].timezone is False
    created = {c.name: c for c in tables["suppliers"].columns}["created_at"]
    assert created.timezone is True and created.default == "now"
    assert tables["orders"].foreign_keys[0].name == "fk_orders_supplier_id_suppliers_id"
    assert tables["suppliers"].unique_constraints[0].name == "uq_suppliers_name"
    assert tables["orders"].indexes[0].name == "ix_orders_supplier_id"


def test_postgres_ddl_matches_the_original_types() -> None:
    metadata = build_metadata(parse_section_list(_example()).schema)
    ddl = str(CreateTable(metadata.tables["orders"]).compile(dialect=postgresql.dialect()))

    assert "closed_at TIMESTAMP WITHOUT TIME ZONE" in ddl
    assert "total NUMERIC(12, 2) DEFAULT '0' NOT NULL" in ddl
    assert "paid BOOLEAN DEFAULT false NOT NULL" in ddl
    assert "CONSTRAINT fk_orders_supplier_id_suppliers_id FOREIGN KEY(supplier_id)" in ddl


def test_routines_create_functions_then_replace_triggers() -> None:
    routines = parse_section_list(_example()).routines

    assert routines[0].startswith('CREATE OR REPLACE FUNCTION "prevent_closed_order_update"() RETURNS TRIGGER')
    assert "RAISE EXCEPTION 'Order is already closed'" in routines[0]
    assert routines[1] == 'DROP TRIGGER IF EXISTS "trg_prevent_closed_order_update" ON "orders"'
    assert routines[2] == (
        'CREATE TRIGGER "trg_prevent_closed_order_update" BEFORE UPDATE ON "orders" '
        'FOR EACH ROW EXECUTE FUNCTION "prevent_closed_order_update"()'
    )


def test_null_to_value_trigger_condition() -> None:
    raw = _example()
    raw[5]["triggers"][0].update(column="closed_at", condition="NULL_TO_VALUE")

    assert parse_section_list(raw).routines[2] == (
        'CREATE TRIGGER "trg_prevent_closed_order_update" BEFORE UPDATE ON "orders" FOR EACH ROW '
        'WHEN (OLD."closed_at" IS NULL AND NEW."closed_at" IS NOT NULL) '
        'EXECUTE FUNCTION "prevent_closed_order_update"()'
    )


def test_long_constraint_names_are_cut_like_postgres() -> None:
    raw = _example()
    long_table = "a_really_long_table_name_for_order_line_attachments"
    raw[0]["tables"].append({"name": long_table, "columns": [
        {"name": "id", "type": "UUID", "primarykey": True},
        {"name": "supplier_reference_id", "type": "UUID"},
    ]})
    raw[1]["fk"].append({"PK": {"table": "suppliers", "column": "id"},
                         "FK": {"table": long_table, "column": "supplier_reference_id"}})

    table = next(t for t in parse_section_list(raw).schema.tables if t.name == long_table)
    assert len(table.foreign_keys[0].name) == 63


@pytest.mark.parametrize(
    ("mutate", "message"),
    [
        (lambda r: r[0]["tables"][0]["columns"][1].update(type="GEOMETRY"), "unsupported type"),
        (lambda r: r[0]["tables"][0]["columns"][1].update(type="VARCHAR(10) DEFAULT foo()"), "DEFAULT"),
        (lambda r: r[1]["fk"][0]["FK"].update(table="nope"), "unknown table 'nope'"),
        (lambda r: r[5]["triggers"][0].update(function="missing"), "unknown function"),
        (lambda r: r[5]["triggers"][0].update(timing="WHENEVER"), "timing"),
        (lambda r: r[4]["functions"][0].update(language="python"), "language"),
        (lambda r: r.append({"views": []}), "unknown section"),
        (lambda r: r.append({"fk": []}), "appears twice"),
        (lambda r: r[0]["tables"][0]["columns"][0].update(primarykey=False), "primary_key"),
    ],
)
def test_invalid_documents_raise_configuration_error(mutate, message) -> None:
    raw = copy.deepcopy(_example())
    mutate(raw)
    with pytest.raises(ConfigurationError, match=message):
        parse_section_list(raw)


def test_loader_detects_the_format_and_builds_on_sqlite(tmp_path: Path) -> None:
    schema = load_schema_config(EXAMPLE)
    assert len(load_schema_routines(EXAMPLE)) == 3
    assert load_schema_routines(Path(__file__).resolve().parents[2] / "examples" / "schema.yaml") == ()

    engine = create_engine(f"sqlite:///{tmp_path / 'x.db'}")
    build_metadata(schema).create_all(engine)
    assert set(inspect(engine).get_table_names()) == {"suppliers", "orders"}
    engine.dispose()


def _config(tmp_path: Path) -> Path:
    path = tmp_path / "krossdb.yaml"
    path.write_text(yaml.safe_dump({"connections": [{
        "name": "primary", "kind": "sqlite",
        "nodes": [{"dsn": f"sqlite+aiosqlite:///{tmp_path / 'app.db'}", "role": "master"}],
    }]}))
    return path


def test_cli_schema_create_refuses_triggers_on_sqlite(tmp_path: Path) -> None:
    result = CliRunner().invoke(app, ["schema", "create", "--connection", "primary",
                                      "--schema", str(EXAMPLE), "--config", str(_config(tmp_path))])
    assert result.exit_code == 1
    assert "PostgreSQL" in result.output


def test_cli_schema_create_accepts_a_section_list_without_routines(tmp_path: Path) -> None:
    schema_path = tmp_path / "db_config.json"
    schema_path.write_text(json.dumps(_example()[:4]))
    result = CliRunner().invoke(app, ["schema", "create", "--connection", "primary",
                                      "--schema", str(schema_path), "--config", str(_config(tmp_path))])
    assert result.exit_code == 0, result.output
    assert "Created 2 table(s)" in result.output


def test_cli_schema_create_reports_invalid_section_list(tmp_path: Path) -> None:
    schema_path = tmp_path / "db_config.json"
    schema_path.write_text(json.dumps([{"tables": []}, {"views": []}]))
    result = CliRunner().invoke(app, ["schema", "create", "--connection", "primary",
                                      "--schema", str(schema_path), "--config", str(_config(tmp_path))])
    assert result.exit_code == 1
    assert "unknown section" in result.output


def test_yaml_section_list_keeps_its_routines(tmp_path: Path) -> None:
    path = tmp_path / "db_config.yaml"
    path.write_text(yaml.safe_dump(_example()))

    assert len(load_schema_routines(path)) == 3
    assert {t.name for t in load_schema_config(path).tables} == {"suppliers", "orders"}


def test_decimal_default_keeps_every_digit() -> None:
    raw = _example()
    raw[0]["tables"][1]["columns"][2]["type"] = "NUMERIC(22,2) DEFAULT 12345678901234567890.12"

    metadata = build_metadata(parse_section_list(raw).schema)
    ddl = str(CreateTable(metadata.tables["orders"]).compile(dialect=postgresql.dialect()))
    assert "DEFAULT '12345678901234567890.12'" in ddl
