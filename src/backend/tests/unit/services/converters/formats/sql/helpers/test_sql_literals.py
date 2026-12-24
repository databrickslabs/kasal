"""String literals in the SQL the converter emits, per dialect.

Databricks reads ``''`` as the end of one literal and the start of the next
(``'It''s'`` is ``Its``, checked on a warehouse) and a backslash as an escape;
ANSI SQL doubles the quote and keeps the backslash. Variable values reach the
filters through the same helper, and as text: ``re.sub`` would otherwise read a
backslash in a value as an escape or a group reference.
"""

from src.services.converters.formats.sql.helpers.sql_aggregations import (
    SQLFilterProcessor,
)
from src.services.converters.formats.sql.helpers.sql_literals import string_literal
from src.services.converters.formats.sql.helpers.sql_structures import (
    SQLStructureExpander,
)
from src.services.converters.formats.sql.models import SQLDialect


def test_each_dialect_writes_its_own_literal():
    assert string_literal("It's\\", SQLDialect.DATABRICKS) == "'It\\'s\\\\'"
    assert string_literal("It's\\", SQLDialect.STANDARD) == "'It''s\\'"


def test_nul_is_dropped_rather_than_refused():
    assert string_literal("a\x00b", SQLDialect.DATABRICKS) == "'ab'"
    assert string_literal("a\x00b", SQLDialect.STANDARD) == "'ab'"


def test_a_structure_filter_variable_is_escaped_and_its_backslash_stays_text():
    expander = SQLStructureExpander(dialect=SQLDialect.DATABRICKS)
    out = expander._substitute_variables_in_filter(
        "region = $var_r AND code IN $var_codes",
        {"r": "O'Neil \\1", "codes": ["a'b", "c"]},
    )
    assert out == "region = 'O\\'Neil \\\\1' AND code IN ('a\\'b', 'c')"


def test_a_filter_processor_variable_is_escaped_per_dialect():
    databricks = SQLFilterProcessor(dialect=SQLDialect.DATABRICKS)
    assert (
        databricks._substitute_variables("x = $var_v", {"v": "O'Neil\\1"})
        == "x = 'O\\'Neil\\\\1'"
    )
    standard = SQLFilterProcessor(dialect=SQLDialect.STANDARD)
    assert standard._substitute_variables("x IN $var_v", {"v": ["a'b"]}) == (
        "x IN ('a''b')"
    )
