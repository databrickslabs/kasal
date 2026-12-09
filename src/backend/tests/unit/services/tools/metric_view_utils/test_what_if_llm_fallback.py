"""With the LLM fallback on, a what-if parameter's value is still decided by the what-if route
(``what_if_values.py``, ``what_if_parameter_route.py``): the model is not asked for a measure that
is only the parameter's value, with or without a supplied value, and an answer that computes with
the parameter's placeholder is refused. Synthetic DAX, a one-table view and a fake model endpoint
that answers every measure it is asked about with a number.
"""

from __future__ import annotations

import json
import re
from unittest.mock import patch

import pytest

from src.services.tools.metric_view_utils import (
    dax_llm_fallback,
    what_if_parameter_route as route,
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
    },
]
_RATE = ("Rate Value", "SELECTEDVALUE('Rate'[Rate])/100")
_ADJUSTED = ("Adjusted", "SUMX(Sales, Sales[quantity] * Sales[sales_amount]) * [Rate Value]")
_INVENTED = "0.00912345678911"


class _Constant:
    """A model that answers a number of its own for every measure, or the SQL it is given."""

    def __init__(self, answers: dict[str, str] | None = None):
        self.answers = answers or {}
        self.asked: list[str] = []

    async def __call__(self, prompt, system_prompt, model, max_tokens=2000):
        names = re.findall(r"name: (.+)", prompt)
        self.asked.extend(names)
        body = [
            {"measure_name": n, "success": True, "sql_expr": self.answers.get(n, _INVENTED), "confidence": "high"}
            for n in names
        ]
        return {"content": json.dumps(body), "usage": {}}


def _run(measures, config, answers=None):
    mapping = [
        {"measure_name": n, "original_name": n, "dax_expression": d, "proposed_allocation": "Sales"}
        for n, d in measures
    ]
    endpoint = _Constant(answers)
    pipeline = MetricViewPipeline(
        mapping=mapping,
        mquery_tables=MQueryParser().parse_json(_MQUERY),
        config=config,
        llm_config={"use_llm_fallback": True},
    )
    with patch.object(dax_llm_fallback, "_call_llm", endpoint):
        spec = pipeline.run()["Sales"]
    by_name = {m.original_name: m for m in [*spec.measures, *spec.untranslatable]}
    return by_name, endpoint, spec


def test_with_a_value_the_parameter_route_wins_and_the_model_is_not_asked():
    measures, endpoint, spec = _run([_RATE], {"what_if_values": {"Rate": 25}})
    rate = measures["Rate Value"]
    assert "Rate Value" not in endpoint.asked
    assert rate.is_translatable and rate.category == "what_if_parameter"
    assert rate.sql_expr == "(what_if_rate)/100"
    assert [(p["name"], p["default"]) for p in spec.parameters] == [("what_if_rate", 25.0)]


def test_in_constant_mode_the_supplied_value_wins_and_the_model_is_not_asked():
    config = {"what_if_values": {"Rate": 25}, "what_if_mode": "constant"}
    measures, endpoint, _ = _run([_RATE], config)
    rate = measures["Rate Value"]
    assert "Rate Value" not in endpoint.asked
    assert rate.is_translatable and rate.category == "what_if_constant"
    assert rate.sql_expr == "0.25"
    assert rate.stated_difference == "fixed at 25; not interactive"


def test_without_a_value_the_measure_stays_a_gap_and_the_model_is_not_asked():
    # Without the column allocation (which drops a measure that reads no table of the input)
    # the measure keeps its place in the view, as in a model that lists the parameter table.
    measures, endpoint, _ = _run([_RATE], {"allocate_by_columns": False})
    rate = measures["Rate Value"]
    assert "Rate Value" not in endpoint.asked
    assert not rate.is_translatable and rate.sql_expr is None
    assert rate.skip_reason.startswith("SELECTEDVALUE of what-if parameter Rate[Rate]: no value")


def test_a_reader_whose_answer_computes_with_the_placeholder_is_refused():
    # The reader's DAX carries the parameter's placeholder inline; the model folds it.
    folded = "SUM(source.quantity * source.sales_amount) * 0.00912345678911"
    measures, endpoint, _ = _run([_RATE, _ADJUSTED], {"what_if_values": {"Rate": 25}}, {"Adjusted": folded})
    adjusted = measures["Adjusted"]
    assert "Adjusted" in endpoint.asked
    assert not adjusted.is_translatable
    assert "what-if parameter" in adjusted.skip_reason


def test_a_reader_whose_answer_keeps_the_placeholder_reads_the_parameter():
    kept = "SUM(source.quantity * source.sales_amount) * (0.912345678911 / 100)"
    measures, _, _ = _run([_RATE, _ADJUSTED], {"what_if_values": {"Rate": 25}}, {"Adjusted": kept})
    adjusted = measures["Adjusted"]
    assert adjusted.is_translatable
    assert adjusted.sql_expr == "SUM(source.quantity * source.sales_amount) * (what_if_rate / 100)"


# ---- the pieces --------------------------------------------------------------------------


def _rows(config, relationships=None):
    rows = [
        {"original_name": "Rate Value", "dax_expression": _RATE[1]},
        {"original_name": "Adjusted", "dax_expression": "SUM(Sales[quantity]) * [Rate Value]"},
        {"original_name": "Label", "dax_expression": 'IF(SELECTEDVALUE(Pick[Pick]) = "A", 1, 2)'},
        {"original_name": "Plain", "dax_expression": "SUM(Sales[quantity])"},
    ]
    return what_if_values.rewrite(rows, config, relationships or [])


@pytest.mark.parametrize(
    "config",
    [{}, {"what_if_values": {"Rate": 25}}, {"what_if_values": {"Rate": 25}, "what_if_mode": "constant"}],
)
def test_only_the_measure_that_is_the_parameter_is_held_from_the_model(config):
    assert what_if_values.held_from_llm(_rows(config)) == frozenset({"rate value"})


def test_a_slicer_on_a_related_table_is_not_held():
    relationships = [{"from_table": "Sales", "to_table": "Rate"}]
    assert what_if_values.held_from_llm(_rows({}, relationships)) == frozenset()


def test_parameter_arithmetic_is_recognised():
    assert route.is_parameter_arithmetic("(0.912345678911)/100")
    assert not route.is_parameter_arithmetic("(25)/100")
    assert not route.is_parameter_arithmetic("SUM(T[c]) * (0.912345678911)")


@pytest.mark.parametrize(
    ("sql", "refused"),
    [
        ("SUM(source.a) * (0.912345678911 / 100)", False),
        ("SUM(source.a) * 0.00912345678911", True),  # computed with
        ("SUM(source.a)", True),  # left out
        ("SUM(source.a) * 0.912345678911 * 0.912345678921", True),  # one the DAX does not read
    ],
)
def test_the_placeholder_must_reach_the_sql_as_written(sql, refused):
    dax = "SUM(T[a]) * ((0.912345678911)/100)"
    assert (route.sentinel_violation(dax, sql) is not None) is refused


def test_a_dax_without_a_parameter_is_not_judged():
    assert route.sentinel_violation("SUM(T[a]) * 2", "SUM(source.a) * 2") is None
