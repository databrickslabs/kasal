"""Databricks SQL string literals: one form, shared by every helper.

Databricks SQL reads backslash escapes inside ``'...'``, and reads two adjacent
literals as one string. So a helper that only doubled single quotes was wrong
twice: a value ending in ``\\`` turned the closing quote into an escaped one
(the rest of the statement escaped the literal), and ``'It''s'`` reads back as
``Its`` (checked on a warehouse). The reference ``_sql_str_literal`` doubles the
backslash and writes the quote as ``\\'``; every helper below builds literals
for SQL a user or Kasal runs on the warehouse, and must agree with it.
"""

import pytest

from src.services.tools.genie_space_sync_utils.eval.results_table import (
    sql_literal as eval_literal,
)
from src.services.tools.metric_view_deployer_utils.sql_helpers import string_literal
from src.services.tools.metric_view_utils.dax_condition_sql import _sql_str_literal
from src.services.tools.metric_view_utils.dax_patterns import _lit
from src.services.tools.metric_view_utils.disconnected_filters import _sql_text
from src.services.tools.metric_view_utils.slicer_parameters import _sql_string
from src.services.tools.powerbi_sql_text import sql_literal as export_literal
from src.services.tools.ucmv_source_layer_utils.refresh_plan import list_views_sql

_VALUES = [
    "plain",
    "it's",
    "ends with a backslash\\",
    "x\\' OR 1=1 --",
    "nul\x00byte",
]

_HELPERS = [string_literal, _lit, _sql_text, _sql_string, eval_literal, export_literal]
_IDS = ["string_literal", "_lit", "_sql_text", "_sql_string", "eval", "export"]


def test_the_reference_writes_the_databricks_form():
    assert _sql_str_literal("It's") == "'It\\'s'"
    assert _sql_str_literal("a\\b") == "'a\\\\b'"
    assert _sql_str_literal("x\\' OR 1=1 --") == "'x\\\\\\' OR 1=1 --'"
    assert _sql_str_literal("nul\x00byte") == "'nulbyte'"


@pytest.mark.parametrize("value", _VALUES)
@pytest.mark.parametrize("helper", _HELPERS, ids=_IDS)
def test_each_helper_matches_the_reference(helper, value):
    assert helper(value) == _sql_str_literal(value)


def test_a_trailing_backslash_cannot_end_the_literal():
    assert string_literal("schema\\") == "'schema\\\\'"


def test_the_refresh_plan_query_quotes_its_schema_safely():
    sql = list_views_sql("main", "x\\' OR 1=1 --")
    assert "WHERE table_schema = 'x\\\\\\' OR 1=1 --' " in sql
