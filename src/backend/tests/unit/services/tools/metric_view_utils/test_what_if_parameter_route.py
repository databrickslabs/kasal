"""A numeric what-if is a parameter of the metric view (option ``what_if_mode``, default ``parameter``).

Synthetic DAX and a one-table view: the measure reads the parameter by name, the parameter's default is
the supplied value (else the DAX alternate), and the YAML ``parameters:`` block carries it.
"""

from __future__ import annotations

from unittest.mock import patch

import pytest

from src.services.tools.metric_view_utils import (
    dax_llm_fallback,
    what_if_parameter_route as route,
    what_if_values,
)
from src.services.tools.metric_view_utils.mquery_parser import MQueryParser
from src.services.tools.metric_view_utils.pipeline import MetricViewPipeline
from src.services.tools.metric_view_utils.slicer_parameter_yaml import (
    parameter_block_lines,
)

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


class _Declines:
    """The model declines every measure it is asked about: only the rules decide."""

    async def __call__(self, prompt, system_prompt, model, max_tokens=2000):
        import json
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


def _run(mapping: list[dict], config: dict):
    pipeline = MetricViewPipeline(
        mapping=[dict(m) for m in mapping],
        mquery_tables=MQueryParser().parse_json(_MQUERY),
        config=config,
        llm_config=None,
        relationships=None,
    )
    with patch.object(dax_llm_fallback, "_call_llm", _Declines()):
        pipeline.run()
    results = pipeline.get_results()
    spec = pipeline.all_specs["Sales"]
    measures = {m.original_name: m for m in [*spec.measures, *spec.untranslatable]}
    return measures, results["limitations"], spec


# ---- the sentinel and the helpers ---------------------------------------------------------


@pytest.mark.parametrize("index", range(route.MAX_PARAMETERS))
def test_each_sentinel_survives_number_formatting(index):
    text = route.sentinel(index)
    assert repr(float(text)) == text
    assert route.sentinel_indexes(f"({text})/100") == [index]


def test_there_is_no_tenth_sentinel():
    with pytest.raises(ValueError):
        route.sentinel(route.MAX_PARAMETERS)


def test_arithmetic_over_parameters_is_its_sql_with_the_names():
    names = {0: "what_if_uplift"}
    assert route.parameter_arithmetic_sql(f"({route.sentinel(0)})/100", names) == (
        "(what_if_uplift)/100"
    )


@pytest.mark.parametrize(
    "text",
    [
        f"SUM(Sales[amount]) * ({route.sentinel(0)})",  # reads a column: not arithmetic only
        f"IF({route.sentinel(0)} > 1, 2, 3)",  # a comparison is not in the grammar
        f"({route.sentinel(1)})/100",  # a sentinel with no name
        "SELECTEDVALUE(Choice[c])/100",  # no sentinel at all
    ],
)
def test_text_that_is_not_parameter_arithmetic_is_refused(text):
    assert route.parameter_arithmetic_sql(text, {0: "what_if_uplift"}) is None


def test_parameter_names_are_unique_and_never_a_plain_column_name():
    registry = route.Registry()
    first = registry.take("Uplift", "Uplift", 25, "supplied")
    second = registry.take("Level", "Uplift", 3, "dax_alternate")
    assert registry.names[first] == "what_if_uplift"
    assert registry.names[second] == "what_if_uplift_2"


def test_the_registry_refuses_a_tenth_parameter():
    registry = route.Registry()
    for index in range(route.MAX_PARAMETERS):
        assert registry.take(f"T{index}", "c", 1, "supplied") == index
    assert registry.take("Extra", "c", 1, "supplied") is None


# ---- the mode ------------------------------------------------------------------------------


def test_parameter_is_the_default_mode_and_constant_is_the_other():
    assert what_if_values.parameter_mode({}) is True
    assert what_if_values.parameter_mode({"what_if_mode": "constant"}) is False
    assert what_if_values.parameter_mode({"what_if_mode": " Parameter "}) is True


def test_any_other_mode_is_refused():
    with pytest.raises(ValueError):
        what_if_values.parameter_mode({"what_if_mode": "interactive"})


# ---- the rewrite ---------------------------------------------------------------------------


def test_a_supplied_value_becomes_a_sentinel_and_keeps_the_original_dax():
    mapping = [dict(_UPLIFT)]
    what_if_values.rewrite(mapping, {"what_if_values": {"Uplift": 25}}, [])
    assert route.has_sentinel(mapping[0]["dax_expression"])
    record = mapping[0]["what_if"]
    assert record["original_dax"] == _UPLIFT["dax_expression"]
    assert record["reads"][0]["variable"] == "what_if_uplift"
    assert record["reads"][0]["value"] == 25.0


def test_the_dependent_reads_the_parameter_measure_inline():
    mapping = [dict(_AMOUNT), dict(_UPLIFT), dict(_DEPENDENT)]
    what_if_values.rewrite(mapping, {"what_if_values": {"Uplift": 25}}, [])
    dependent = mapping[2]["dax_expression"]
    assert "[Uplift Value]" not in dependent
    assert route.has_sentinel(dependent)


# ---- the view ------------------------------------------------------------------------------


def test_a_supplied_value_is_the_default_of_a_view_parameter_the_measures_read():
    measures, limitations, spec = _run(
        [_AMOUNT, _UPLIFT, _DEPENDENT], {"what_if_values": {"Uplift": 25}}
    )
    parameter = measures["Uplift Value"]
    assert parameter.is_translatable
    assert parameter.sql_expr == "(what_if_uplift)/100"
    assert parameter.category == "what_if_parameter"
    assert parameter.what_if_note.endswith("FROM <view>(what_if_uplift => <value>)")
    assert "default 25" in parameter.what_if_note
    dependent = measures["Uplifted Amount"]
    assert dependent.is_translatable
    assert dependent.sql_expr.endswith("* ((what_if_uplift)/100)")
    assert [p["name"] for p in spec.parameters] == ["what_if_uplift"]
    assert spec.parameters[0]["default"] == 25.0
    assert limitations["what_if_parameters"]["parameters"][0]["variable"] == (
        "what_if_uplift"
    )


def test_the_yaml_parameters_block_has_a_bare_numeric_default():
    _, _, spec = _run(
        [_AMOUNT, _UPLIFT, _DEPENDENT], {"what_if_values": {"Uplift": 25}}
    )
    lines = parameter_block_lines(spec.parameters, [m.sql_expr for m in spec.measures])
    assert lines == [
        "parameters:",
        "  # Uplift[Uplift]: what-if value, default 25; passed at query time",
        "  - name: what_if_uplift",
        "    data_type: double",
        "    default: 25",
        "",
    ]


def test_the_dax_alternate_is_the_default_when_nothing_is_supplied():
    measures, _, spec = _run([_AMOUNT, _ALTERNATE], {})
    level = measures["Level Value"]
    assert level.is_translatable and level.sql_expr == "(what_if_level)"
    assert spec.parameters[0]["default"] == 3.0


def test_an_unfixed_parameter_is_still_a_gap_naming_the_option():
    measures, limitations, _ = _run([_AMOUNT, _UPLIFT, _DEPENDENT], {})
    assert "Uplift Value" not in measures
    assert not measures["Uplifted Amount"].is_translatable
    report = limitations["what_if_parameters"]["parameters"][0]
    assert report["value"] is None and report["source"] is None


def test_the_constant_mode_keeps_the_fixed_value():
    measures, _, spec = _run(
        [_AMOUNT, _UPLIFT, _DEPENDENT],
        {"what_if_values": {"Uplift": 25}, "what_if_mode": "constant"},
    )
    assert measures["Uplift Value"].sql_expr == "0.25"
    assert spec.parameters == []
