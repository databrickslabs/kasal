"""How filter conditions become WHERE terms."""

import pytest

from src.services.converters.formats.sql.helpers.sql_filters import (
    expand_filter_groups,
    process_filters,
    substitute_filter_variables,
)
from src.services.converters.formats.sql.models import SQLDefinition, SQLDialect


def _definition(filters=None, variables=None):
    return SQLDefinition(
        description="d",
        technical_name="d",
        filters=filters,
        default_variables=variables or {},
    )


def test_groups_flatten_and_a_scalar_group_is_one_filter():
    assert expand_filter_groups({"g": {"a": "x = 1"}, "solo": 5}) == {
        "a": "x = 1",
        "solo": "5",
    }
    assert expand_filter_groups(None) == {}


@pytest.mark.parametrize(
    "value,written",
    [(["EU", "US"], "('EU', 'US')"), (3, "3"), (2.5, "2.5"), ("EU", "'EU'")],
)
def test_a_variable_is_written_as_a_literal(value, written):
    out = substitute_filter_variables(
        "region IN $var_r", {"r": value}, None, SQLDialect.STANDARD
    )
    assert out == f"region IN {written}"


def test_a_filter_group_wins_over_a_variable_of_the_same_name():
    out = substitute_filter_variables(
        "$r", {"r": "var"}, {"r": "grp"}, SQLDialect.STANDARD
    )
    assert out == "'grp'"


def test_databricks_escapes_a_quote_with_a_backslash():
    out = substitute_filter_variables(
        "name = $n", {"n": "It's"}, None, SQLDialect.DATABRICKS
    )
    assert out == "name = 'It\\'s'"


def test_query_filter_expands_to_its_group_and_terms_are_kept_once():
    definition = _definition(
        filters={"query_filter": {"a": "x = 1", "b": "y = 2"}},
        variables={},
    )
    terms = process_filters(
        ["$query_filter", "x = 1", "", "z = 3"], definition, SQLDialect.STANDARD
    )
    assert terms == ["x = 1", "y = 2", "z = 3"]


def test_query_filter_with_no_filters_adds_nothing():
    terms = process_filters(
        ["$query_filter", "a = 1"], _definition(), SQLDialect.STANDARD
    )
    assert terms == ["a = 1"]
