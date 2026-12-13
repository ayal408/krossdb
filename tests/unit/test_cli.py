"""Tests for the ``krossdb`` console script (version, init, health, schema create).

``schema init-migrations`` is covered in ``test_migrations.py``. Everything here
runs against a file-backed SQLite database, so no Docker is needed.
"""

from __future__ import annotations

import sqlite3
from contextlib import closing
from pathlib import Path

import pytest
import yaml
from typer.testing import CliRunner

from krossdb.cli.main import app

pytestmark = pytest.mark.unit

runner = CliRunner()

EXAMPLE_SCHEMA = Path(__file__).resolve().parents[2] / "examples" / "schema.yaml"


def _write_config(path: Path, db_file: Path | None = None) -> Path:
    connections = []
    if db_file is not None:
        connections.append(
            {
                "name": "primary",
                "kind": "sqlite",
                "nodes": [{"dsn": f"sqlite+aiosqlite:///{db_file}", "role": "master"}],
            }
        )
    path.write_text(yaml.safe_dump({"connections": connections}), encoding="utf-8")
    return path


# --- version / help -----------------------------------------------------------


def test_no_args_shows_help() -> None:
    result = runner.invoke(app, [])
    assert "Usage" in result.output


def test_version_prints_something() -> None:
    result = runner.invoke(app, ["version"])
    assert result.exit_code == 0
    assert result.output.strip()


# --- init ---------------------------------------------------------------------


def test_init_writes_valid_template(tmp_path: Path) -> None:
    from krossdb.core.config import ConnectionConfig

    out = tmp_path / "krossdb.yaml"
    result = runner.invoke(app, ["init", "--output", str(out)])

    assert result.exit_code == 0, result.output
    raw = yaml.safe_load(out.read_text(encoding="utf-8"))
    config = ConnectionConfig.model_validate(raw["connections"][0])
    assert config.name == "primary"


def test_init_refuses_to_overwrite_without_force(tmp_path: Path) -> None:
    out = tmp_path / "krossdb.yaml"
    out.write_text("keep me", encoding="utf-8")

    result = runner.invoke(app, ["init", "--output", str(out)])

    assert result.exit_code == 1
    assert "already exists" in result.output
    assert out.read_text(encoding="utf-8") == "keep me"


def test_init_force_overwrites(tmp_path: Path) -> None:
    out = tmp_path / "krossdb.yaml"
    out.write_text("old", encoding="utf-8")

    result = runner.invoke(app, ["init", "--output", str(out), "--force"])

    assert result.exit_code == 0, result.output
    assert "connections:" in out.read_text(encoding="utf-8")


# --- health -------------------------------------------------------------------


def test_health_missing_config(tmp_path: Path) -> None:
    result = runner.invoke(app, ["health", "--config", str(tmp_path / "nope.yaml")])
    assert result.exit_code == 1
    assert "Config file not found" in result.output


def test_health_no_connections(tmp_path: Path) -> None:
    config = _write_config(tmp_path / "krossdb.yaml")
    result = runner.invoke(app, ["health", "--config", str(config)])
    assert result.exit_code == 0
    assert "No connections defined" in result.output


def test_health_reports_healthy_sqlite(tmp_path: Path) -> None:
    config = _write_config(tmp_path / "krossdb.yaml", tmp_path / "app.db")
    result = runner.invoke(app, ["health", "--config", str(config)])
    assert result.exit_code == 0, result.output
    assert "primary: healthy" in result.output


# --- schema create ------------------------------------------------------------


def test_schema_create_missing_config(tmp_path: Path) -> None:
    result = runner.invoke(
        app,
        ["schema", "create", "--connection", "primary", "--schema", str(EXAMPLE_SCHEMA),
         "--config", str(tmp_path / "nope.yaml")],
    )
    assert result.exit_code == 1
    assert "Config file not found" in result.output


@pytest.mark.parametrize("extra", [[], ["--metadata", "x:y", "--schema", "s.yaml"]])
def test_schema_create_needs_exactly_one_source(tmp_path: Path, extra: list[str]) -> None:
    config = _write_config(tmp_path / "krossdb.yaml", tmp_path / "app.db")
    result = runner.invoke(
        app, ["schema", "create", "--connection", "primary", "--config", str(config), *extra]
    )
    assert result.exit_code == 1
    assert "exactly one of --metadata or --schema" in result.output


def test_schema_create_rejects_bad_metadata_path(tmp_path: Path) -> None:
    config = _write_config(tmp_path / "krossdb.yaml", tmp_path / "app.db")
    result = runner.invoke(
        app,
        ["schema", "create", "--connection", "primary", "--metadata", "no_colon_here",
         "--config", str(config)],
    )
    assert result.exit_code == 1
    assert "module.path:attribute_name" in result.output


def test_schema_create_from_yaml_creates_tables(tmp_path: Path) -> None:
    db_file = tmp_path / "app.db"
    config = _write_config(tmp_path / "krossdb.yaml", db_file)

    result = runner.invoke(
        app,
        ["schema", "create", "--connection", "primary", "--schema", str(EXAMPLE_SCHEMA),
         "--config", str(config)],
    )

    assert result.exit_code == 0, result.output
    with closing(sqlite3.connect(db_file)) as conn:
        tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert {"suppliers", "widgets"} <= tables
