"""SUMX over a row expression of the fact's own columns (``dax_sumx_terms.match_sumx_row``)."""

import pytest

from src.services.tools.metric_view_utils.dax_sumx_terms import (
    match_sumx_row,
    translate_sumx_terms,
)


def test_a_discounted_row_is_the_sum_of_the_row_sql():
    dax = "SUMX(Sales, Sales[quantity] * Sales[unit_price] * (1 - Sales[discount_rate]))"
    assert match_sumx_row(dax) == {
        "table": "Sales",
        "sql": "SUM(source.quantity * source.unit_price * (1 - source.discount_rate))",
    }


def test_quoted_table_and_nested_parentheses():
    dax = "SUMX('Sales', ('Sales'[a] + 2) * (Sales[b] - 1))"
    assert match_sumx_row(dax)["sql"] == "SUM((source.a + 2) * (source.b - 1))"


@pytest.mark.parametrize(
    "dax",
    [
        "SUMX(Sales, Sales[a] / Sales[b])",  # division: a NULLIF guard is not a row rule here
        "SUMX(Sales, Other[a] * 2)",  # a column of another table
        "SUMX(Sales, 2 * 3)",  # no column: not a row over the fact
        "SUMX(Sales, Sales[a] * [Measure])",  # a measure reference
        "SUMX(Sales, IF(Sales[a] > 1, Sales[a]))",  # a function
        "SUMX(Sales, Sales[a] * Sales[b]) + 1",  # not one SUMX
    ],
)
def test_other_expressions_are_not_matched(dax):
    assert match_sumx_row(dax) is None


def test_the_iterator_table_must_be_the_measures_fact():
    match = match_sumx_row("SUMX(Product, Product[price] * 2)")
    assert translate_sumx_terms(match, "Sales") == (
        None,
        "SUMX over Product, which is not the fact Sales",
    )
    assert translate_sumx_terms(match, "Product")[0] == "SUM(source.price * 2)"
