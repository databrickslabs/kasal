"""The LLM fallback's approximation round, with a fake model endpoint and a made-up one-table model.

The fake declines every measure in the exact round. In the approximation round it answers each with
the SQL given below: a plain approximation is placed and labelled; an answer with no statement of
what differs, a bare number for a DAX that is not one, and SQL reading a column the view does not
have are refused, each keeping its reason. A measure that reads the approximated one is translated
when it is offered again and carries the label. With ``approximations: off`` there is no second
round and nothing is placed.
"""

from __future__ import annotations

import json
import re
from unittest.mock import patch

from src.services.tools.metric_view_utils import dax_llm_endpoint, dax_llm_fallback
from src.services.tools.metric_view_utils.dax_llm_approximation import (
    APPROXIMATION_MODE,
    eligible,
    settle,
)
from src.services.tools.metric_view_utils.data_classes import TranslationResult
from src.services.tools.metric_view_utils.mquery_parser import MQueryParser
from src.services.tools.metric_view_utils.pipeline import MetricViewPipeline
from src.services.tools.metric_view_utils.yaml_emitter import emit_yaml

_MQUERY = [
    {
        "table_name": "Sales",
        "transpiled_sql": (
            "SELECT channel, SUM(quantity) AS quantity, SUM(sales_amount) AS sales_amount "
            "FROM cat.sch.sales GROUP BY channel"
        ),
        "validation_passed": "Yes",
    },
]
#: DAX no rule translates (a context function with no view form).
_ODD = "SUMX(FILTER(ALLSELECTED(Sales), Sales[quantity] > 1), Sales[sales_amount])"
_MEASURES = [
    ("Selected Sales", _ODD),
    ("Selected Sales Doubled", "[Selected Sales] * 2"),
    ("No Note", _ODD.replace("> 1", "> 2")),
    ("Folded", "SUMX(ALLSELECTED(Sales), Sales[sales_amount])"),
    ("Bad Column", _ODD.replace("> 1", "> 4")),
    # Reads a measure that has no translation (a what-if value with none supplied).
    ("Rate Value", "SELECTEDVALUE('Rate'[Rate])/100"),
    ("Adjusted", "SUMX(ALLSELECTED(Sales), Sales[quantity]) * [Rate Value]"),
]
_APPROX = {
    "Selected Sales": (
        "SUM(source.sales_amount) FILTER (WHERE source.quantity > 1)",
        "ALLSELECTED(Sales) read as all rows: equal where no slicer filters Sales",
    ),
    "No Note": ("SUM(source.sales_amount) FILTER (WHERE source.quantity > 2)", ""),
    "Folded": ("42", "the selection is fixed"),
    "Bad Column": (
        "SUM(source.sales_amount * source.no_such_column) FILTER (WHERE source.quantity > 4)",
        "reads the closest column",
    ),
    # The model's own number for the missing measure: must never be asked for.
    "Adjusted": ("SUM(source.quantity) * 0", "Rate Value read as 0"),
}


class _Endpoint:
    """Declines in the exact round; answers ``_APPROX`` in the approximation round. A reader of
    ``selected_sales`` is translated once that measure is offered as a MEASURE() reference."""

    def __init__(self):
        self.modes: list[str] = []
        self.approximation_asked: list[str] = []

    async def __call__(self, prompt, system_prompt, model, max_tokens=2000):
        approximating = "APPROXIMATION MODE" in prompt
        self.modes.append("approximate" if approximating else "exact")
        names = re.findall(r"name: (.+)", prompt)
        if approximating:
            self.approximation_asked.extend(names)
        available = prompt.split("## Available MEASURE() references (already translated)")[1]
        available = available.split("\n")[1]
        body = []
        for name in names:
            if approximating and name in _APPROX:
                sql, note = _APPROX[name]
                body.append(
                    {"measure_name": name, "success": True, "sql_expr": sql,
                     "approximation": note or None, "confidence": "low"}
                )
            elif name == "Selected Sales Doubled" and "selected_sales" in available:
                body.append(
                    {"measure_name": name, "success": True,
                     "sql_expr": "MEASURE(selected_sales) * 2", "confidence": "high"}
                )
            else:
                body.append(
                    {"measure_name": name, "success": False, "dax_class": "unsupported",
                     "error": "ALLSELECTED has no metric-view form"}
                )
        return {"content": json.dumps(body), "usage": {}}


def _run(config):
    mapping = [
        {"measure_name": n, "original_name": n, "dax_expression": d, "proposed_allocation": "Sales"}
        for n, d in _MEASURES
    ]
    endpoint = _Endpoint()
    pipeline = MetricViewPipeline(
        mapping=mapping,
        mquery_tables=MQueryParser().parse_json(_MQUERY),
        config=config,
        llm_config={"use_llm_fallback": True},
    )
    with patch.object(dax_llm_endpoint, "call_llm", endpoint):
        spec = pipeline.run()["Sales"]
    by_name = {m.original_name: m for m in [*spec.measures, *spec.untranslatable]}
    return by_name, endpoint, spec, pipeline


def test_an_approximation_is_placed_and_labelled():
    measures, endpoint, spec, pipeline = _run({})
    placed = measures["Selected Sales"]
    assert placed in spec.measures
    assert placed.sql_expr == "SUM(source.sales_amount) FILTER (WHERE source.quantity > 1)"
    assert placed.approximation.startswith("ALLSELECTED(Sales) read as all rows")
    assert not placed.stated_difference
    assert "approximate" in endpoint.modes
    yaml_text = emit_yaml(spec)
    assert "APPROXIMATION: ALLSELECTED(Sales) read as all rows" in yaml_text
    listed = pipeline._limitations["approximations"]
    assert listed["by_source"].get("llm") == 1


def test_the_label_propagates_to_a_dependent():
    measures, *_ = _run({})
    doubled = measures["Selected Sales Doubled"]
    assert doubled.is_translatable and doubled.sql_expr == "MEASURE(selected_sales) * 2"
    assert doubled.approximation.startswith("through [Selected Sales]: ALLSELECTED(Sales)")


def test_an_answer_without_a_statement_is_refused():
    measures, _, spec, _ = _run({})
    gap = measures["No Note"]
    assert gap in spec.untranslatable and not gap.approximation
    assert gap.skip_reason.startswith("LLM declined")
    assert "approximation refused: the answer does not state what differs" in gap.skip_reason


def test_a_guard_failure_is_still_a_refusal():
    measures, _, spec, _ = _run({})
    for name, guard in (
        ("Folded", "DAX column(s) of the view not read in the SQL"),
        ("Bad Column", "the SQL reads source.no_such_column, which is not a column"),
    ):
        gap = measures[name]
        assert gap in spec.untranslatable, name
        assert not gap.approximation and not gap.is_translatable
        assert f"approximation refused: {guard}" in gap.skip_reason, gap.skip_reason


def test_a_measure_that_reads_an_untranslated_one_is_never_offered():
    """Its closest form would put a number of the model's own in place of the missing measure."""
    measures, endpoint, spec, _ = _run({})
    assert "Adjusted" not in endpoint.approximation_asked
    assert "Selected Sales" in endpoint.approximation_asked
    assert measures["Adjusted"] in spec.untranslatable
    assert not measures["Adjusted"].approximation


def test_off_asks_once_and_places_nothing():
    measures, endpoint, spec, pipeline = _run({"approximations": "off"})
    assert set(endpoint.modes) == {"exact"}
    assert not any(m.approximation for m in measures.values())
    assert measures["Selected Sales"] in spec.untranslatable
    assert "approximations" not in pipeline._limitations


def _declined(reason, dax_class="unsupported", **fields):
    return TranslationResult(
        measure_name="m", original_name="M", sql_expr=None, is_translatable=False,
        skip_reason=reason, dax_expression="SUM(x)", confidence="", category="dax",
        dax_class=dax_class, **fields,
    )


def test_only_the_not_exactly_expressible_refusals_are_offered():
    assert eligible(_declined("LLM declined [unsupported] — no UC metric-view equivalent"))
    assert eligible(
        _declined(
            "a condition is not one ISFILTERED/HASONEVALUE/ISINSCOPE test of a column or "
            "table: ISFILTERED(A) || ISFILTERED(B)", dax_class=None,
        )
    )
    # An exact answer a guard rejected is offered (the guard still judges the approximation);
    # once offered, never again. Text is not a number; nothing translated is offered.
    assert eligible(_declined("LLM translation rejected: a bare constant"))
    assert eligible(_declined("LLM declined [out_of_scope] — reads another fact", "out_of_scope"))
    for once in ("approximation refused: x", "approximation declined: x", "not approximated: x"):
        assert not eligible(_declined(f"LLM declined [unsupported]; {once}"))
    assert not eligible(_declined("LLM declined [display_layer]", dax_class="display_layer"))
    assert not eligible(_declined("FORMAT function (display-only)", dax_class=None))
    assert "approximation" in APPROXIMATION_MODE


def test_a_bare_number_for_a_measure_is_refused_by_the_constant_guard():
    measure = _declined("LLM declined [unsupported] — no UC metric-view equivalent")
    measure.dax_expression = "CALCULATE(SUM(Sales[sales_amount]), ALLSELECTED(Sales))"
    answer = {"success": True, "sql_expr": "1234.5", "approximation": "the total of the data"}
    assert not settle(measure, answer, dax_llm_fallback._apply_parsed)
    assert not measure.is_translatable and not measure.approximation
    assert "approximation refused: " in measure.skip_reason
    assert measure.skip_reason.startswith("LLM declined")


async def _reads_the_base(prompt, system_prompt, model, max_tokens=2000):
    names = re.findall(r"name: (.+)", prompt)
    body = [
        {"measure_name": n, "success": True, "sql_expr": "MEASURE(sales_total)", "confidence": "high"}
        for n in names
    ]
    return {"content": json.dumps(body), "usage": {}}


def _allselected_run(config):
    measures = [
        ("Sales Total", "SUM(Sales[sales_amount])"),
        ("Channel Total", "CALCULATE([Sales Total], ALLSELECTED(Sales[channel]))"),
    ]
    pipeline = MetricViewPipeline(
        mapping=[
            {"measure_name": n, "original_name": n, "dax_expression": d, "proposed_allocation": "Sales"}
            for n, d in measures
        ],
        mquery_tables=MQueryParser().parse_json(_MQUERY),
        config=config,
        llm_config={"use_llm_fallback": True},
    )
    with patch.object(dax_llm_endpoint, "call_llm", _reads_the_base):
        spec = pipeline.run()["Sales"]
    return {m.original_name: m for m in [*spec.measures, *spec.untranslatable]}


def test_a_models_allselected_answer_is_read_as_all_like_a_rules():
    """The exact answer MEASURE(base) for CALCULATE([base], ALLSELECTED(c)) gets the window over c
    and the rule's label; with the option off it keeps the removal guard's refusal."""
    total = _allselected_run({})["Channel Total"]
    assert total.is_translatable
    assert total.window_spec == [{"order": "channel", "range": "all"}]
    assert total.approximation.startswith("ALLSELECTED('Sales'[channel]) read as ALL")
    refused = _allselected_run({"approximations": "off"})["Channel Total"]
    assert not refused.is_translatable and not refused.approximation
    assert refused.skip_reason.startswith("LLM translation rejected: filter-context removal")
