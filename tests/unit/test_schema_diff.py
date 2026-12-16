"""krossdb schema diff: SQL for the changes bootstrap won't make by itself."""

from __future__ import annotations

import pytest
from sqlalchemy import (
    BigInteger,
    Column,
    Index,
    Integer,
    MetaData,
    Numeric,
    String,
    Table,
    Text,
    create_engine,
    text,
)

from krossdb.core.exceptions import ConfigurationError
from krossdb.migrations import diff_sql, next_revision_path
from krossdb.migrations.diff import _type_warning

pytestmark = pytest.mark.unit


@pytest.fixture
def engine():
    engine = create_engine("sqlite://")
    with engine.begin() as connection:
        connection.execute(text("CREATE TABLE people (id INTEGER NOT NULL PRIMARY KEY, tel TEXT, note TEXT, a INTEGER, b INTEGER)"))
        connection.execute(text("CREATE INDEX ix_people_key ON people (a)"))
        connection.execute(text("CREATE INDEX ix_people_old ON people (b)"))
        connection.execute(text("INSERT INTO people VALUES (1, '050', 'hi', 1, 2)"))
    yield engine
    engine.dispose()


def _metadata(*extra):
    metadata = MetaData()
    Table("people", metadata, Column("id", Integer, primary_key=True),
          Column("a", Integer), Column("b", Integer), *extra)
    return metadata


def test_drops_are_notes_unless_asked_and_data_is_never_touched(engine):
    metadata = _metadata(Column("phone", Text), Index("ix_people_key", "b"))
    with engine.connect() as connection:
        result = diff_sql(connection, metadata)
    sql = [s.sql for s in result.statements]
    # the index changed under the same name: drop + create, in that order
    assert sql == ["DROP INDEX ix_people_key;", "CREATE INDEX ix_people_key ON people (b);"]
    notes = "\n".join(result.notes)
    assert "people.tel is not in the schema" in notes
    assert "--rename people.tel=phone" in notes
    assert "ix_people_old" in notes
    rendered = result.render()
    assert "-- ALTER TABLE people DROP COLUMN tel;" in rendered
    with engine.connect() as connection:
        assert connection.execute(text("SELECT tel, note FROM people")).one() == ("050", "hi")


def test_include_drops_writes_them_with_a_warning(engine):
    with engine.connect() as connection:
        result = diff_sql(connection, _metadata(Index("ix_people_key", "a")), include_drops=True)
    sql = [s.sql for s in result.statements]
    assert "ALTER TABLE people DROP COLUMN tel;" in sql
    assert "ALTER TABLE people DROP COLUMN note;" in sql
    assert "DROP INDEX ix_people_old;" in sql
    assert any("all its data" in w for w in result.warnings)


def test_rename_replaces_drop_and_new_empty_column(engine):
    metadata = _metadata(Column("phone", Text), Column("note", Text), Index("ix_people_key", "a"),
                         Index("ix_people_old", "b"))
    with engine.connect() as connection:
        result = diff_sql(connection, metadata, renames={("people", "tel"): "phone"})
    assert [s.sql for s in result.statements] == [
        'ALTER TABLE people DROP COLUMN phone;',
        'ALTER TABLE people RENAME COLUMN tel TO phone;',
    ]
    assert result.notes == ()
    # what bootstrap does first (add the new column), then the file
    with engine.begin() as connection:
        connection.execute(text("ALTER TABLE people ADD COLUMN phone TEXT"))
        for statement in result.statements:
            connection.execute(text(statement.sql))
    with engine.connect() as connection:
        assert connection.execute(text("SELECT phone FROM people")).scalar_one() == "050"
        assert diff_sql(connection, metadata).statements == ()


def test_rename_of_a_column_that_is_not_dropped_is_refused(engine):
    with engine.connect() as connection, pytest.raises(ConfigurationError, match="not a column"):
        diff_sql(connection, _metadata(Column("tel", Text)), renames={("people", "tel"): "phone"})


@pytest.mark.parametrize(("old", "new", "expected"), [
    (String(50), String(30), "shorter"),
    (String(30), String(50), ""),
    (Text(), String(30), "shorter"),
    (BigInteger(), Integer(), "smaller"),
    (Integer(), BigInteger(), ""),
    (Numeric(10, 2), Numeric(10, 0), "precision"),
    (String(10), Integer(), "converts every value"),
])
def test_type_warnings(old, new, expected):
    warning = _type_warning("t.c", old, new)
    assert (expected in warning) if expected else warning == ""


def test_next_revision_path(tmp_path):
    assert next_revision_path(tmp_path, "first").name == "0001_first.sql"
    (tmp_path / "0007_x.sql").write_text("SELECT 1;", encoding="utf-8")
    assert next_revision_path(tmp_path, "types").name == "0008_types.sql"
    with pytest.raises(ConfigurationError):
        next_revision_path(tmp_path, "Bad Name")
    with pytest.raises(ConfigurationError):
        next_revision_path(tmp_path / "missing", "x")


def test_cli_diff_writes_the_next_file_then_refuses_until_it_is_applied(tmp_path):
    import yaml
    from typer.testing import CliRunner

    from krossdb.cli.commands.schema import app

    db = tmp_path / "app.db"
    sync = create_engine(f"sqlite:///{db}")
    with sync.begin() as connection:
        connection.execute(text("CREATE TABLE people (id INTEGER NOT NULL PRIMARY KEY, tel TEXT)"))
    sync.dispose()
    config = tmp_path / "krossdb.yaml"
    config.write_text(yaml.safe_dump({"connections": [{
        "name": "primary", "kind": "sqlite",
        "nodes": [{"dsn": f"sqlite+aiosqlite:///{db}", "role": "master"}],
    }]}), encoding="utf-8")
    schema = tmp_path / "schema.yaml"
    schema.write_text(yaml.safe_dump({"tables": [{"name": "people", "columns": [
        {"name": "id", "type": "integer", "primary_key": True},
        {"name": "phone", "type": "text"},
    ]}]}), encoding="utf-8")
    folder = tmp_path / "migrations"
    folder.mkdir()
    base = ["diff", "--connection", "primary", "--schema", str(schema), "--migrations", str(folder),
            "-c", str(config)]

    nothing = CliRunner().invoke(app, base)
    assert nothing.exit_code == 0, nothing.output
    assert "No statements to write." in nothing.output
    assert "--rename people.tel=phone" in nothing.output
    assert list(folder.iterdir()) == []

    wrote = CliRunner().invoke(app, [*base, "--rename", "people.tel=phone", "--name", "rename_tel"])
    assert wrote.exit_code == 0, wrote.output
    assert (folder / "0001_rename_tel.sql").read_text(encoding="utf-8").count("RENAME COLUMN tel TO phone") == 1

    stale = CliRunner().invoke(app, base)
    assert stale.exit_code == 1
    assert "not applied" in stale.output

    bad = CliRunner().invoke(app, [*base, "--rename", "people-tel"])
    assert bad.exit_code == 1
