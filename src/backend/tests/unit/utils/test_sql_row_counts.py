"""row_counts_statement: one SELECT, one COUNT column per table, in order."""

import sqlite3

import pytest

from src.utils.sql_compose import Identifier
from src.utils.sql_row_counts import row_counts_statement


def test_renders_one_column_per_table_in_order():
    statement = row_counts_statement(
        [Identifier("kasal", "agents", quote=True), Identifier("tasks", quote=True)]
    )

    assert statement.render("postgresql") == (
        'SELECT (SELECT COUNT(*) FROM "kasal"."agents") AS c0, '
        '(SELECT COUNT(*) FROM "tasks") AS c1'
    )


def test_the_one_row_lines_up_with_the_tables():
    conn = sqlite3.connect(":memory:")
    conn.executescript(
        "CREATE TABLE a (x); CREATE TABLE b (x); INSERT INTO b VALUES (1), (2);"
    )
    statement = row_counts_statement(
        [Identifier("a", quote=True), Identifier("b", quote=True)]
    )

    assert conn.execute(statement.render("sqlite")).fetchone() == (0, 2)


def test_no_tables_is_refused():
    with pytest.raises(ValueError):
        row_counts_statement([])
