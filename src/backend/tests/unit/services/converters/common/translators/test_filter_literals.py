"""Quotes inside KPI filter values survive the trip to DAX.

A variable value is written into the SQL-style filter with its quote doubled,
and the Power BI converter reads such a literal whole and writes the DAX string
of the same text (a double quote inside it doubled). Before, a value holding a
quote ended its literal early, the regexes read only up to the first quote, and
AND, OR and NULL were rewritten inside values too.
"""

import pytest

from src.services.converters.common.translators.filter_literals import (
    dax_string,
    outside_literals,
    sql_literals_to_dax,
    sql_string,
)
from src.services.converters.common.translators.filters import FilterResolver
from src.services.converters.formats.powerbi.yaml_to_dax import DAXGenerator


def test_literal_forms():
    assert sql_string("O'Neil") == "'O''Neil'"
    assert dax_string('say "hi"') == '"say ""hi"""'
    assert sql_literals_to_dax("('a''b', 'c)d')") == '("a\'b", "c)d")'
    assert outside_literals("x AND 'R AND D'", lambda s: s.replace("AND", "&&")) == (
        "x && 'R AND D'"
    )


def test_a_variable_value_keeps_its_quote():
    resolver = FilterResolver()
    assert resolver._resolve_variables("region = $var_r", {"r": "O'Neil"}) == (
        "region = 'O''Neil'"
    )
    assert resolver._resolve_variables("region = '$var_r'", {"r": "O'Neil"}) == (
        "region = 'O''Neil'"
    )
    assert resolver._resolve_variables("r IN $var_r", {"r": ["a'b", "c"]}) == (
        "r IN ('a''b', 'c')"
    )


def test_a_structured_filter_writes_escaped_dax():
    out = FilterResolver()._format_dax_filter("bic_name", "=", 'say "hi"')
    assert out == '\'Name\'[bic_name] = "say ""hi"""'
    assert FilterResolver()._format_dax_filter("bic_o'x", "!=", "v") == (
        "'O''X'[bic_o'x] <> \"v\""
    )


@pytest.mark.parametrize(
    "sql, dax",
    [
        ("region = 'O''Neil'", 'Sales[region] = "O\'Neil"'),
        ("name = 'say \"hi\"'", 'Sales[name] = "say ""hi"""'),
        ("region IN ('a''b', 'c)d')", 'Sales[region] IN {"a\'b", "c)d"}'),
        (
            "region NOT IN ('x', 'y''z')",
            'NOT Sales[region] IN {"x", "y\'z"}',
        ),
        (
            "name = 'R AND D' AND status = 'NULL'",
            'Sales[name] = "R AND D" && Sales[status] = "NULL"',
        ),
    ],
)
def test_a_filter_literal_becomes_the_dax_string_of_the_same_text(sql, dax):
    assert DAXGenerator().convert_filter_to_dax(sql, "Sales") == dax


def test_a_variable_with_a_quote_reaches_dax_as_written():
    resolved = FilterResolver()._resolve_variables("region = $var_r", {"r": "O'Neil"})
    assert DAXGenerator().convert_filter_to_dax(resolved, "Sales") == (
        'Sales[region] = "O\'Neil"'
    )
