"""sequence_resync_statement: one SELECT of setval calls, names bound or quoted."""

import pytest

from src.utils.sql_sequences import (
    OWNED_SEQUENCES_SQL,
    OwnedSequence,
    sequence_resync_statement,
)


def test_one_setval_column_per_sequence_with_bound_names_and_floors():
    statement, params = sequence_resync_statement(
        [
            OwnedSequence("kasal", "tools_id_seq", "tools", "id", 1000),
            OwnedSequence("kasal", "users_id_seq", "users", "id"),
        ]
    )

    assert statement.render("postgresql") == (
        "SELECT setval(CAST(:seq0 AS regclass), GREATEST(COALESCE("
        '(SELECT MAX("id") FROM "kasal"."tools"), 0) + 1, :floor0), false) AS s0, '
        "setval(CAST(:seq1 AS regclass), GREATEST(COALESCE("
        '(SELECT MAX("id") FROM "kasal"."users"), 0) + 1, :floor1), false) AS s1'
    )
    assert params == {
        "seq0": '"kasal"."tools_id_seq"',
        "floor0": 1000,
        "seq1": '"kasal"."users_id_seq"',
        "floor1": 1,
    }


def test_a_quote_in_a_catalog_name_stays_inside_its_identifier():
    statement, params = sequence_resync_statement(
        [OwnedSequence("kasal", 'odd"seq', 'odd"table', "id")]
    )

    assert 'FROM "kasal"."odd""table"' in statement.render("postgresql")
    assert params["seq0"] == '"kasal"."odd""seq"'


def test_no_sequences_is_refused():
    with pytest.raises(ValueError):
        sequence_resync_statement([])


def test_the_catalog_query_reads_owned_sequences_only():
    assert "deptype IN ('a', 'i')" in OWNED_SEQUENCES_SQL
    assert ":schema" in OWNED_SEQUENCES_SQL
