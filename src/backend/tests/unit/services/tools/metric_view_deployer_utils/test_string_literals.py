"""Databricks SQL string literals: every helper escapes the backslash first.

Databricks SQL reads backslash escapes inside ``'...'``. A helper that only
doubled single quotes let a value ending in ``\\`` turn the closing quote into
an escaped one, so the rest of the statement escaped the literal. The three
helpers below build literals for statements Kasal runs on the warehouse; each
must agree with the reference ``_sql_str_literal``.
"""

import pytest

from src.services.tools.metric_view_deployer_utils.sql_helpers import string_literal
from src.services.tools.metric_view_utils.dax_condition_sql import _sql_str_literal
from src.services.tools.metric_view_utils.dax_patterns import _lit
from src.services.tools.ucmv_source_layer_utils.refresh_plan import list_views_sql

_VALUES = [
    "plain",
    "it's",
    "ends with a backslash\\",
    "x\\' OR 1=1 --",
    "nul\x00byte",
]


@pytest.mark.parametrize("value", _VALUES)
@pytest.mark.parametrize(
    "helper", [string_literal, _lit], ids=["string_literal", "_lit"]
)
def test_each_helper_matches_the_reference(helper, value):
    assert helper(value) == _sql_str_literal(value)


def test_a_trailing_backslash_cannot_end_the_literal():
    assert string_literal("schema\\") == "'schema\\\\'"


def test_the_refresh_plan_query_quotes_its_schema_safely():
    sql = list_views_sql("main", "x\\' OR 1=1 --")
    assert "WHERE table_schema = 'x\\\\'' OR 1=1 --' " in sql
