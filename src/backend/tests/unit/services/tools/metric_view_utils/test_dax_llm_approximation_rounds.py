"""The approximation round's reach: which refusals are offered, dependencies first, and the reason
each measure keeps. A fake model endpoint and a made-up one-table model ("Ship").

* ``Item Share`` is an iterator over a ratio measure. Its exact answer nests an aggregate and the
  guard rejects it; in the approximation round it is offered with that reason, and its answer
  (the ratio at the query's grain) is placed with the label.
* ``Combined`` reads ``Item Share`` and is declined while ``item_share`` is missing; once that is
  placed it gets one more exact offer and is translated; ``Combined Ratio`` reads ``Combined`` and
  follows the same way (dependencies first, each a level deeper). Both inherit the label.
* ``Plant Rate`` switches on ``ISFILTERED``; its grand-total branch reads ``Combined``, which the
  rules rebuild from ``[Item Share] + [Unit Total]`` except for ``Item Share``: the branch reads
  the view's translation of that one, and the measure is placed with the selection's stated
  difference and the inherited label.
* the model's ``out_of_scope`` class is offered (its answer passes the guards); ``display_layer``
  never is; a measure declined twice keeps both reasons; one waiting for a what-if measure is
  never offered and says so.
"""

from __future__ import annotations

import json
import re
from unittest.mock import patch

from src.services.tools.metric_view_utils import dax_llm_fallback
from src.services.tools.metric_view_utils.mquery_parser import MQueryParser
from src.services.tools.metric_view_utils.pipeline import MetricViewPipeline

_MQUERY = [
    {
        "table_name": "Ship",
        "transpiled_sql": (
            "SELECT region, item, SUM(units) AS units, SUM(weight) AS weight "
            "FROM cat.sch.ship GROUP BY region, item"
        ),
        "validation_passed": "Yes",
    },
]
_MEASURES = [
    ("Unit Total", "SUM(Ship[units])"),
    ("Unit Rate", "DIVIDE(SUM(Ship[weight]), SUM(Ship[units]))"),
    (
        "Item Share",
        "DIVIDE(SUMX(SUMMARIZE(Ship, Ship[region], Ship[item]), "
        "[Unit Rate] * CALCULATE(SUM(Ship[units]))), 1000)",
    ),
    ("Combined", "[Item Share] + [Unit Total]"),
    ("Combined Ratio", "DIVIDE([Combined], [Unit Total]) * 100"),
    ("Plant Rate", "IF(ISFILTERED(Ship[region]), BLANK(), DIVIDE([Combined], [Unit Total], BLANK()))"),
    ("Wide Units", "SUMX(FILTER(ALLSELECTED(Ship), Ship[units] > 3), Ship[units])"),
    ("Label Text", "SUMX(FILTER(ALLSELECTED(Ship), Ship[units] > 4), Ship[units])"),
    ("Twice Declined", "SUMX(FILTER(ALLSELECTED(Ship), Ship[units] > 5), Ship[units])"),
    ("Rate Value", "SELECTEDVALUE('Rate'[Rate])/100"),
    ("Rated Units", "SUMX(ALLSELECTED(Ship), Ship[units]) * [Rate Value]"),
]
_LABEL = "the ratio at the query's grain, not per region and item: equal grouped by region and item"


def _answer(name, sql, approximation=None):
    body = {"measure_name": name, "success": True, "sql_expr": sql, "confidence": "low"}
    if approximation:
        body["approximation"] = approximation
    return body


def _decline(name, dax_class="unsupported", error="no metric-view form"):
    return {"measure_name": name, "success": False, "dax_class": dax_class, "error": error}


class _Endpoint:
    def __init__(self):
        self.calls: list[tuple[str, list[str]]] = []

    async def __call__(self, prompt, system_prompt, model, max_tokens=2000):
        approximating = "APPROXIMATION MODE" in prompt
        names = re.findall(r"name: (.+)", prompt)
        self.calls.append(("approximate" if approximating else "exact", names))
        available = prompt.split("## Available MEASURE() references (already translated)")[1]
        available = available.split("\n")[1]
        return {"content": json.dumps([self._one(n, approximating, available) for n in names])}

    @staticmethod
    def _one(name, approximating, available):
        if name == "Item Share":
            if approximating:
                return _answer(name, "MEASURE(unit_rate) * SUM(source.units) / 1000", _LABEL)
            return _answer(name, "SUM(MEASURE(unit_rate) * SUM(source.units)) / 1000")
        if name == "Combined" and "item_share" in available:
            return _answer(name, "MEASURE(item_share) + MEASURE(unit_total)")
        if name == "Combined Ratio" and re.search(r"\bcombined\b", available):
            return _answer(name, "MEASURE(combined) / NULLIF(MEASURE(unit_total), 0) * 100")
        if name == "Wide Units":
            if approximating:
                return _answer(
                    name,
                    "SUM(source.units) FILTER (WHERE source.units > 3)",
                    "ALLSELECTED(Ship) read as all rows: equal where no slicer filters Ship",
                )
            return _decline(name, "out_of_scope", "reads outside the fact")
        if name == "Label Text":
            return _decline(name, "display_layer", "formatting")
        if name == "Rated Units" and approximating:
            return _answer(name, "SUM(source.units) * 0", "Rate Value read as 0")
        return _decline(name, error="still no closest form" if approximating else "no form")


def _run(config=None):
    endpoint = _Endpoint()
    pipeline = MetricViewPipeline(
        mapping=[
            {"measure_name": n, "original_name": n, "dax_expression": d, "proposed_allocation": "Ship"}
            for n, d in _MEASURES
        ],
        mquery_tables=MQueryParser().parse_json(_MQUERY),
        config={"selection_measures": "parameter", **(config or {})},
        llm_config={"use_llm_fallback": True},
    )
    with patch.object(dax_llm_fallback, "_call_llm", endpoint):
        spec = pipeline.run()["Ship"]
    return {m.original_name: m for m in [*spec.measures, *spec.untranslatable]}, endpoint, spec


def _asked(endpoint, mode):
    return [name for kind, names in endpoint.calls if kind == mode for name in names]


def test_a_guard_rejected_measure_is_offered_and_placed_when_its_answer_keeps_the_guard():
    measures, endpoint, spec = _run()
    share = measures["Item Share"]
    assert "Item Share" in _asked(endpoint, "approximate")
    assert share in spec.measures and share.approximation == _LABEL
    assert share.sql_expr == "MEASURE(unit_rate) * SUM(source.units) / 1000"


def test_readers_follow_their_dependency_level_by_level_and_inherit_the_label():
    measures, endpoint, spec = _run()
    combined, ratio = measures["Combined"], measures["Combined Ratio"]
    assert combined in spec.measures and ratio in spec.measures
    assert "MEASURE(item_share)" in combined.sql_expr and "MEASURE(unit_total)" in combined.sql_expr
    assert combined.approximation.startswith("through [Item Share]: ")
    assert ratio.approximation.startswith("through [Item Share]: ")
    # Both were translated exactly once their dependency was there, never approximated.
    assert "Combined" not in _asked(endpoint, "approximate")
    assert "Combined Ratio" not in _asked(endpoint, "approximate")


def test_a_selection_switch_reads_the_views_translation_at_its_grand_total():
    measures, _, spec = _run()
    rate = measures["Plant Rate"]
    assert rate in spec.measures, rate.skip_reason
    assert "MEASURE(item_share)" in rate.sql_expr  # [Combined] rebuilt, [Item Share] read
    assert rate.stated_difference.startswith("selection: the branch Power BI takes at the grand total")
    assert rate.approximation.startswith("through [Item Share]: ")


def test_the_models_out_of_scope_class_is_offered_and_display_is_not():
    measures, endpoint, spec = _run()
    assert measures["Wide Units"] in spec.measures
    assert measures["Wide Units"].approximation.startswith("ALLSELECTED(Ship) read as all rows")
    assert "Label Text" not in _asked(endpoint, "approximate")
    assert measures["Label Text"] in spec.untranslatable


def test_each_outcome_stays_in_the_reason():
    measures, endpoint, spec = _run()
    twice = measures["Twice Declined"]
    assert twice in spec.untranslatable
    assert twice.skip_reason.startswith("LLM declined")
    assert "approximation declined: still no closest form" in twice.skip_reason
    assert _asked(endpoint, "approximate").count("Twice Declined") == 1
    rated = measures["Rated Units"]
    assert rated in spec.untranslatable and not rated.approximation
    assert "Rated Units" not in _asked(endpoint, "approximate")
    assert "not approximated: reads [rate value], which has no translation" in rated.skip_reason


def test_off_changes_nothing():
    measures, endpoint, spec = _run({"approximations": "off"})
    assert not _asked(endpoint, "approximate")
    assert not any(m.approximation for m in measures.values())
    assert measures["Item Share"] in spec.untranslatable
    assert measures["Item Share"].skip_reason == "LLM translation rejected: aggregate inside an aggregate"


def test_an_approximation_that_leaves_out_another_facts_terms_is_refused():
    """The made-up model gets a second fact, Returns; a Ship measure that adds its rows cannot be
    approximated by leaving them out (their absence read as 0), whatever the statement says."""
    from src.services.tools.metric_view_utils.dax_llm_approximation import settle
    from src.services.tools.metric_view_utils.data_classes import TranslationResult
    from src.services.tools.metric_view_utils.llm_answer_checks import (
        KnownNames,
        known_names,
        other_fact_violation,
    )

    tables = MQueryParser().parse_json(
        [*_MQUERY, {"table_name": "Returns", "validation_passed": "Yes",
                    "transpiled_sql": "SELECT region, SUM(qty) AS qty FROM cat.sch.ret GROUP BY region"}]
    )
    known = known_names("Ship", [], tables, {}, [])
    assert known.other_facts == frozenset({"Returns"})
    dax = "SUM(Ship[units]) - SUM(Returns[qty])"
    assert other_fact_violation(dax, known).startswith("the DAX reads Returns, another fact")
    assert other_fact_violation("SUM(Ship[units])", known) is None
    assert other_fact_violation(dax, KnownNames()) is None
    measure = TranslationResult(
        measure_name="net_units", original_name="Net Units", sql_expr=None,
        is_translatable=False, skip_reason="LLM declined [out_of_scope] — reads Returns",
        dax_expression=dax, confidence="", category="dax",
    )
    answer = {"success": True, "sql_expr": "SUM(source.units)",
              "approximation": "Returns left out: equal where nothing is returned"}

    def apply(m, parsed, usage):
        dax_llm_fallback._apply_parsed(m, parsed, usage, known_names=known)

    assert not settle(measure, answer, apply)
    assert not measure.is_translatable and not measure.approximation
    assert "approximation refused: the DAX reads Returns, another fact" in measure.skip_reason
    # The exact round is not judged by this check (it never leaves terms out by statement).
    exact = TranslationResult(
        measure_name="net_units", original_name="Net Units", sql_expr=None,
        is_translatable=False, skip_reason="", dax_expression=dax, confidence="", category="dax",
    )
    dax_llm_fallback._apply_parsed(
        exact, {"success": True, "sql_expr": "SUM(source.units)"},
        known_names=known,
    )
    assert "another fact" not in exact.skip_reason


def test_only_the_row_iterator_check_is_lifted_for_a_stated_approximation():
    from src.services.tools.metric_view_utils.sql_measure_sanitizer import rejection_reason

    dax = dict(_MEASURES)["Item Share"]
    grain = "MEASURE(unit_rate) * SUM(source.units) / 1000"
    assert rejection_reason(dax, grain).startswith("row iterator over a bare [name]")
    assert rejection_reason(dax, grain, approximated=True) is None
    nested = "SUM(MEASURE(unit_rate) * SUM(source.units)) / 1000"
    assert rejection_reason(dax, nested, approximated=True) == "aggregate inside an aggregate"
