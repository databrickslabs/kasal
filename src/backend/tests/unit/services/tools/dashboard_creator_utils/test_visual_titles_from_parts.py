"""Tool 78 reads the titles from the report definition parts, and the creator's widget
records a measure format it cannot map in the coverage note (the widget keeps the default).
"""

from src.services.tools.dashboard_creator_utils.visual_types import rule_for
from src.services.tools.dashboard_creator_utils.widgets import VisualFields, build_spec
from src.services.tools.powerbi_report_references_utils.references import (
    extract_visual_references,
)
from src.services.tools.powerbi_report_references_utils.visuals import parse_visuals

from . import retail_report_fixture as fx


def test_tool_78_reads_title_and_hidden_title_from_the_definition_parts():
    parts = fx.report_definition()["definition"]["parts"]
    refs = {r["visual_id"]: r for r in extract_visual_references(parse_visuals(parts))}
    assert (refs["v_sales_card"]["title"], refs["v_sales_card"]["title_shown"]) == (
        "Total sales",
        True,
    )
    assert (refs["v_region_bar"]["title"], refs["v_region_bar"]["title_shown"]) == (
        "",
        False,
    )
    # the fixture's parts carry no field bindings (queryState is empty), so a visual without a
    # title object has no automatic title here; the automatic title is covered by the pipeline test
    assert (refs["v_year_line"]["title"], refs["v_year_line"]["title_shown"]) == (
        "",
        True,
    )


def test_a_scientific_measure_format_is_named_in_the_note_and_keeps_the_default():
    fields = VisualFields(
        dims=["category"],
        measures=["sales_amount"],
        formats={
            "sales_amount": {
                "type": "number",
                "abbreviation": "scientific",
                "decimal_places": {"type": "max", "places": 2},
            }
        },
    )
    spec, status, note = build_spec(fields, rule_for("clusteredBarChart"), "t")
    assert "format" not in spec["encodings"]["y"]
    assert status == "approximated"
    assert "sales_amount" in note and "scientific" in note
