"""A Databricks string literal inside the metric-view YAML parses back as written.

Databricks writes a quote inside a literal as ``\\'`` and a backslash as ``\\\\``.
A YAML double-quoted scalar reads a backslash as an escape too (``\\'`` is not one
it knows), so each place that hand-writes such a scalar must escape the backslash
for YAML as well; the YAML must decode to the SQL exactly.
"""

import pytest
import yaml

from src.services.tools.metric_view_utils.data_classes import TranslationResult
from src.services.tools.metric_view_utils.dax_condition_sql import _sql_str_literal
from src.services.tools.metric_view_utils.metadata_generator import MetadataGenerator
from src.services.tools.metric_view_utils.slicer_parameter_yaml import _sql_default
from src.services.tools.metric_view_utils.yaml_measure_render import (
    render_dax_measures,
)


def _measure(sql: str) -> TranslationResult:
    return TranslationResult(
        measure_name="m",
        original_name="m",
        sql_expr=sql,
        is_translatable=True,
        skip_reason="",
        dax_expression="x",
        confidence="high",
        category="single_table",
    )


@pytest.mark.parametrize(
    "value",
    ["O'Neil \\ x", 'say "hi"', 'O\'Neil says "hi" \\'],
    ids=["quote-and-backslash", "double-quote", "both-quotes"],
)
def test_a_measure_filter_literal_survives_the_yaml(value):
    sql = f"SUM(source.a) FILTER (WHERE source.b = {_sql_str_literal(value)})"
    lines: list[str] = []
    render_dax_measures(lines, [_measure(sql)], {}, MetadataGenerator(), "_bp", None)
    parsed = yaml.safe_load("measures:\n" + "\n".join(lines))
    assert parsed["measures"][0]["expr"] == sql


def test_a_slicer_default_survives_the_yaml():
    value = 'Brand\'s \\ "x"'
    parsed = yaml.safe_load("default: " + _sql_default(value))
    assert parsed["default"] == _sql_str_literal(value)
    assert parsed["default"] == "'Brand\\'s \\\\ \"x\"'"
