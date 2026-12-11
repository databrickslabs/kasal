"""A what-if parameter (``SELECTEDVALUE`` over a disconnected table) fixed at a supplied value, or at
the DAX's own numeric alternate, is a constant of the view (``what_if_values.py``). Synthetic DAX and a
one-table view.
"""

from __future__ import annotations

import json
from unittest.mock import patch

import pytest

from src.services.tools.metric_view_utils import (
    dax_llm_fallback,
    what_if_report,
    what_if_values,
)
from src.services.tools.metric_view_utils.mquery_parser import MQueryParser
from src.services.tools.metric_view_utils.pipeline import MetricViewPipeline

_MQUERY = [
    {
        "table_name": "Sales",
        "transpiled_sql": (
            "SELECT channel, SUM(quantity) AS quantity, SUM(sales_amount) AS sales_amount "
            "FROM cat.sch.sales GROUP BY channel"
        ),
        "validation_passed": "Yes",
    }
]


def _measure(name: str, dax: str) -> dict:
    return {
        "measure_name": name,
        "original_name": name,
        "dax_expression": dax,
        "proposed_allocation": "Sales",
    }


_AMOUNT = _measure("Sales Amount", "SUM(Sales[sales_amount])")
_UPLIFT = _measure("Uplift Value", "SELECTEDVALUE('Uplift'[Uplift])/100")
_DEPENDENT = _measure("Uplifted Amount", "[Sales Amount] * [Uplift Value]")
_ALTERNATE = _measure("Level Value", "SELECTEDVALUE(Level[level], 3)")
_TEXT_PICK = _measure(
    "Pick",
    'SWITCH(SELECTEDVALUE(Choice[choice]), "A", [Sales Amount], [Sales Amount])',
)


class _Declines:
    """The model declines every measure it is asked about, so only the rules decide."""

    async def __call__(self, prompt, system_prompt, model, max_tokens=2000):
        import re

        names = re.findall(r"name: (.+)", prompt)
        body = [
            {
                "measure_name": n,
                "success": False,
                "sql_expr": None,
                "dax_class": "architecture_change",
                "confidence": "low",
                "explanation": "",
                "error": "declined",
            }
            for n in names
        ]
        return {"content": json.dumps(body), "usage": {}}


def _run(mapping: list[dict], config: dict, relationships: list[dict] | None = None):
    pipeline = MetricViewPipeline(
        mapping=[dict(m) for m in mapping],
        mquery_tables=MQueryParser().parse_json(_MQUERY),
        config=config,
        llm_config=None,
        relationships=relationships,
    )
    with patch.object(dax_llm_fallback, "_call_llm", _Declines()):
        pipeline.run()
    results = pipeline.get_results()
    spec = pipeline.all_specs["Sales"]
    measures = {m.original_name: m for m in [*spec.measures, *spec.untranslatable]}
    return measures, results["limitations"]


# ---- the option --------------------------------------------------------------------------


def test_the_option_is_a_mapping_or_its_json_text():
    assert what_if_values.parse_option({"Uplift": 25}) == {"Uplift": 25.0}
    assert what_if_values.parse_option('{"Uplift[Uplift]": 2.5}') == {
        "Uplift[Uplift]": 2.5
    }
    assert what_if_values.parse_option(None) == {}
    assert what_if_values.parse_option("  ") == {}


@pytest.mark.parametrize(
    "raw",
    ["[1, 2]", '{"Uplift": "25"}', '{"Uplift": true}', '{"Uplift": NaN}', "not json"],
)
def test_the_option_refuses_what_is_not_a_number_per_table(raw):
    with pytest.raises(ValueError):
        what_if_values.parse_option(raw)


# ---- the rewrite -------------------------------------------------------------------------


def test_a_supplied_value_replaces_the_read_and_keeps_the_original_dax():
    mapping = [dict(_UPLIFT)]
    what_if_values.rewrite(
        mapping, {"what_if_values": {"Uplift": 25}, "what_if_mode": "constant"}, []
    )
    assert mapping[0]["dax_expression"] == "(25)/100"
    assert mapping[0]["what_if"]["original_dax"] == _UPLIFT["dax_expression"]
    assert mapping[0]["what_if"]["reads"][0]["source"] == "supplied"


def test_the_dax_alternate_is_used_when_nothing_is_supplied():
    mapping = [dict(_ALTERNATE)]
    what_if_values.rewrite(mapping, {"what_if_mode": "constant"}, [])
    assert mapping[0]["dax_expression"] == "(3)"
    assert mapping[0]["what_if"]["reads"][0]["source"] == "dax_alternate"


def test_a_read_with_no_value_stays_and_is_recorded_without_one():
    mapping = [dict(_UPLIFT)]
    what_if_values.rewrite(mapping, {}, [])
    assert mapping[0]["dax_expression"] == _UPLIFT["dax_expression"]
    assert mapping[0]["what_if"]["reads"][0]["value"] is None


def test_a_connected_table_is_a_slicer_on_a_dimension_not_a_parameter():
    mapping = [dict(_UPLIFT)]
    relationships = [{"from_table": "Sales", "to_table": "Uplift"}]
    what_if_values.rewrite(mapping, {"what_if_values": {"Uplift": 25}}, relationships)
    assert mapping[0]["dax_expression"] == _UPLIFT["dax_expression"]
    assert mapping[0]["what_if"]["reads"][0]["connected"] is True


# ---- the view ----------------------------------------------------------------------------


def test_a_supplied_value_makes_the_measure_a_constant_with_its_note_and_the_readers_translate():
    measures, _ = _run(
        [_AMOUNT, _UPLIFT, _DEPENDENT],
        {"what_if_values": {"Uplift": 25}, "what_if_mode": "constant"},
    )
    constant = measures["Uplift Value"]
    assert constant.is_translatable and constant.sql_expr == "0.25"
    assert constant.dax_expression == _UPLIFT["dax_expression"]
    assert constant.what_if_note == (
        " · what-if parameter Uplift fixed at 25; not interactive in the metric view"
    )
    dependent = measures["Uplifted Amount"]
    assert dependent.is_translatable and "(0.25)" in dependent.sql_expr


def test_a_numeric_alternate_without_a_value_is_the_alternate():
    measures, _ = _run([_AMOUNT, _ALTERNATE], {"what_if_mode": "constant"})
    level = measures["Level Value"]
    assert level.is_translatable and level.sql_expr == "3"


def test_an_unfixed_numeric_parameter_is_reported_with_its_dependents_and_is_not_translated():
    measures, limitations = _run([_AMOUNT, _UPLIFT, _DEPENDENT], {})
    # The measure that reads the parameter is not in the view (allocation drops it without a
    # table of the model, as before this option); the report still names it and its dependents.
    assert "Uplift Value" not in measures
    assert not measures["Uplifted Amount"].is_translatable
    params = limitations["what_if_parameters"]["parameters"]
    assert params[0]["value"] is None
    assert params[0]["measures"] == ["uplift value"]
    assert "uplifted amount" in params[0]["dependents"]


def test_a_text_selector_keeps_the_rules_reason_and_is_not_offered_a_number():
    measures, _ = _run([_AMOUNT, _TEXT_PICK], {})
    assert "what_if_values" not in (measures["Pick"].skip_reason or "")


def test_an_option_that_names_no_parameter_of_the_model_is_reported_not_applied():
    _, limitations = _run([_AMOUNT, _UPLIFT], {"what_if_values": {"Nowhere": 1}})
    assert limitations["what_if_parameters"]["not_read"] == ["Nowhere"]


def test_the_report_section_lists_each_parameter_its_value_and_its_dependents():
    _, limitations = _run(
        [_AMOUNT, _UPLIFT, _DEPENDENT],
        {"what_if_values": {"Uplift": 25}, "what_if_mode": "constant"},
    )
    lines = what_if_report.what_if_lines(limitations)
    text = "\n".join(lines)
    assert "## What-if parameters" in text
    assert (
        "| `Uplift[Uplift]` | 25 | supplied | uplift value | uplifted amount |" in text
    )
    assert what_if_report.what_if_lines({}) == []
