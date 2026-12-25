"""Tests for the markdown report and DAX-to-SQL seams of the field-parameter export."""

import pytest

from src.services.tools.powerbi_field_parameters_utils import markdown_report
from src.services.tools.powerbi_field_parameters_utils.markdown_report import (
    MarkdownReport,
    format_markdown_report,
)
from src.services.tools.powerbi_field_parameters_utils.sql_translation import (
    calc_item_sql_pattern,
    translate_dax_to_sql,
)


def _report(**overrides) -> MarkdownReport:
    base = dict(
        workspace_id="ws",
        dataset_id="ds",
        field_parameters=[],
        calculation_groups=[],
        referenced_measures=[],
        target_catalog="cat",
        target_schema="sch",
        include_sql_translation=True,
        include_metadata_tables=True,
    )
    base.update(overrides)
    return MarkdownReport(**base)


def test_summary_counts_items_and_sections_are_ordered():
    cgs = [
        {
            "name": "Time",
            "precedence": 1,
            "items": [{"name": "YTD", "expression": "e", "ordinal": 0}],
        }
    ]
    out = format_markdown_report(_report(calculation_groups=cgs))
    assert out.index("## Calculation Groups") < out.index("## Unity Catalog SQL")
    assert out.index("## SQL Translation Patterns") < out.index("## Summary")
    assert "- **Total Calculation Items**: 1" in out


def test_time_intelligence_example_only_for_time_groups():
    cgs = [
        {
            "name": "Format",
            "precedence": 1,
            "items": [{"name": "YTD", "expression": "e", "ordinal": 0}],
        }
    ]
    out = format_markdown_report(_report(calculation_groups=cgs))
    assert "Format - SQL Equivalents" not in out
    assert "-- YTD: Filter from start of year" not in out


def test_non_integer_ordinal_still_raises_like_int():
    fps = [
        {
            "name": "P",
            "items": [
                {
                    "label": "a",
                    "source_table": "t",
                    "source_measure": "m",
                    "ordinal": None,
                }
            ],
        }
    ]
    with pytest.raises(TypeError, match="int\\(\\) argument must be"):
        format_markdown_report(_report(field_parameters=fps))


@pytest.mark.parametrize(
    "item_name, marker",
    [
        ("CURRENT", "-- Current:"),
        ("YTD", "-- YTD: Filter from start of year"),
        ("mtd", "-- MTD: Filter from start of month"),
        ("Prior Year", "-- PY:"),
        ("YoY", "-- YoY %:"),
        ("Year Over Year", "-- YoY %:"),
        ("Other", None),
    ],
)
def test_time_intelligence_example_selection(item_name, marker):
    example = markdown_report._time_intelligence_example(item_name)
    if marker is None:
        assert example is None
    else:
        assert example is not None and example[0].startswith(marker)


def test_translate_word_boundaries_and_divide():
    assert translate_dax_to_sql("DISTINCTCOUNT(Sales[Id])") == "COUNT(DISTINCT Id)"
    assert translate_dax_to_sql("COUNT(Sales[Id])") == "COUNT(Id)"
    assert (
        translate_dax_to_sql("DIVIDE(SUM(t[a]), SUM(t[b]))")
        == "(SUM(a)) / NULLIF(SUM(b), 0)"
    )
    assert translate_dax_to_sql(None) == "NULL"


def test_calc_item_pattern_selection():
    assert calc_item_sql_pattern("current") == "{measure}"
    assert calc_item_sql_pattern("LY").startswith("SUM({measure}) WHERE year")
    assert calc_item_sql_pattern("Anything") == "{measure}"
