"""The shared SQL identifier validator and quoter (``src.utils.sql_identifiers``)."""

import sqlite3

import pytest

from src.utils.sql_identifiers import (
    SAFE_IDENTIFIER_RE,
    quote_identifier,
    validate_identifier,
)


@pytest.mark.parametrize("name", ["agents", "_private", "Table1", "a_b_c_9"])
def test_a_plain_identifier_is_returned_unchanged(name):
    assert validate_identifier(name) == name


@pytest.mark.parametrize(
    "name",
    [
        "",
        None,
        "1abc",
        "has space",
        "bad-name",
        "schema.table",
        'x"; DROP TABLE users; --',
        "agents\n",  # re.match on a ^...$ pattern used to accept this
        "agents\r\n",
    ],
)
def test_anything_else_is_refused(name):
    with pytest.raises(ValueError, match="Invalid SQL table name"):
        validate_identifier(name, "table name")


def test_the_pattern_is_anchored_for_plain_match_callers():
    assert SAFE_IDENTIFIER_RE.match("valid_name")
    assert not SAFE_IDENTIFIER_RE.match("has space")


@pytest.mark.parametrize(
    "module_path",
    [
        "src.db.session",
        "src.services.databricks.lakebase.schema",
        "src.services.databricks.lakebase.migration",
        "src.services.databricks.lakebase.table_counts",
    ],
)
def test_every_module_validator_is_the_shared_one(module_path):
    """The per-module copies are gone; each name still resolves and is strict."""
    import importlib

    module = importlib.import_module(module_path)
    assert module._validate_identifier is validate_identifier
    with pytest.raises(ValueError):
        module._validate_identifier("agents\n", "table name")


def test_the_backup_repository_uses_the_shared_rule():
    from src.repositories.database_backup_repository import DatabaseBackupRepository

    assert DatabaseBackupRepository._SAFE_IDENTIFIER_RE is SAFE_IDENTIFIER_RE
    with pytest.raises(ValueError):
        DatabaseBackupRepository._validate_identifier("agents\n", "table name")


def test_quote_doubles_an_embedded_quote():
    assert quote_identifier("plain") == '"plain"'
    assert quote_identifier('fk"name') == '"fk""name"'


@pytest.mark.parametrize("name", ["", None, "a\x00b"])
def test_quote_refuses_what_no_database_accepts(name):
    with pytest.raises(ValueError):
        quote_identifier(name)


def test_a_quoted_hostile_name_stays_one_identifier():
    con = sqlite3.connect(":memory:")
    hostile = 'x"; DROP TABLE keep; --'
    con.execute("CREATE TABLE keep (id INTEGER)")
    con.execute(f"CREATE TABLE {quote_identifier(hostile)} (id INTEGER)")
    names = {row[0] for row in con.execute("SELECT name FROM sqlite_master")}
    assert names == {"keep", hostile}
