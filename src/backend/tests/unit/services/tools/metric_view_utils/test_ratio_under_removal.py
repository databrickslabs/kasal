"""A ratio under a removed context, ``CALCULATE(<arithmetic of aggregates>, ALL(Dim[col]))``, is the same
arithmetic over ``range: all`` helpers of its leaves (``ratio_under_removal.py``). Synthetic DAX and a
one-table view with the removed column as a dimension.
"""

from __future__ import annotations

import json
from unittest.mock import patch

from src.services.tools.metric_view_utils import (
    dax_llm_endpoint,
    ratio_under_removal,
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

_AMOUNT = {
    "measure_name": "Sales Amount",
    "original_name": "Sales Amount",
    "dax_expression": "SUM(Sales[sales_amount])",
    "proposed_allocation": "Sales",
}
_QUANTITY = {
    "measure_name": "Quantity",
    "original_name": "Quantity",
    "dax_expression": "SUM(Sales[quantity])",
    "proposed_allocation": "Sales",
}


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


def _run(mapping: list[dict]):
    pipeline = MetricViewPipeline(
        mapping=[dict(m) for m in mapping],
        mquery_tables=MQueryParser().parse_json(_MQUERY),
        config={},
        llm_config=None,
    )
    with patch.object(dax_llm_endpoint, "call_llm", _Declines()):
        spec = pipeline.run()["Sales"]
    # A helper shares the ratio's name in the view, so it is keyed by its measure name.
    return {
        (m.measure_name if m.helper_of else m.original_name): m
        for m in [*spec.measures, *spec.untranslatable]
    }


def _ratio(name: str, dax: str) -> dict:
    return {
        "measure_name": name,
        "original_name": name,
        "dax_expression": dax,
        "proposed_allocation": "Sales",
    }


# ---- the DAX grammar -------------------------------------------------------------------


def test_constant_value_evaluates_literal_arithmetic():
    assert ratio_under_removal.constant_value("(25)/100") == 0.25
    assert ratio_under_removal.constant_value("ROUND(2.345,2)") == 2.35
    assert ratio_under_removal.constant_value("DIVIDE(1,0,7)") == 7.0


def test_constant_value_is_none_for_a_reference_or_a_blank():
    assert ratio_under_removal.constant_value("[Sales Amount]/2") is None
    assert ratio_under_removal.constant_value("DIVIDE(1,0)") is None


def test_ratio_parts_needs_only_removals_and_no_row_filter():
    parts = ratio_under_removal.ratio_parts(
        "CALCULATE(DIVIDE([A],[B]), ALL(Sales[channel]))"
    )
    assert parts is not None and parts[0] == "DIVIDE([A],[B])"
    assert parts[1] == [{"table": "Sales", "column": "channel"}]
    assert (
        ratio_under_removal.ratio_parts(
            'CALCULATE(DIVIDE([A],[B]), Sales[channel] = "x")'
        )
        is None
    )
    assert ratio_under_removal.ratio_parts("DIVIDE([A],[B])") is None


# ---- the view -----------------------------------------------------------------------------


def test_a_ratio_of_two_aggregates_under_a_removed_dimension_is_the_ratio_of_their_helpers():
    measures = _run(
        [
            _AMOUNT,
            _QUANTITY,
            _ratio(
                "Amount per Unit",
                "CALCULATE(DIVIDE([Sales Amount],[Quantity]), ALL(Sales[channel]))",
            ),
        ]
    )
    ratio = measures["Amount per Unit"]
    assert ratio.is_translatable and ratio.category == "removed_ratio"
    assert ratio.sql_expr == (
        "(MEASURE(sales_amount_all) / NULLIF(MEASURE(quantity_all), 0))"
    )
    helper = measures["sales_amount_all"]
    assert helper.window_spec == [{"order": "channel", "range": "all"}]
    assert helper.helper_of == "Amount per Unit"
    assert measures["quantity_all"].window_spec == [
        {"order": "channel", "range": "all"}
    ]


def test_a_ratio_built_on_another_measure_is_expanded_from_its_dax():
    rate = _ratio(
        "Rate",
        "DIVIDE(ROUND(DIVIDE([Quantity],[Sales Amount],0)*100,0),100,0)",
    )
    measures = _run(
        [
            _AMOUNT,
            _QUANTITY,
            rate,
            _ratio("Rate Total", "CALCULATE([Rate], ALL(Sales[channel]))"),
        ]
    )
    total = measures["Rate Total"]
    assert total.is_translatable and total.category == "removed_ratio"
    assert "MEASURE(quantity_all)" in total.sql_expr
    assert "MEASURE(sales_amount_all)" in total.sql_expr
    assert "ROUND(" in total.sql_expr and "/ 100" in total.sql_expr


def test_a_removal_the_view_cannot_place_is_not_translated_as_a_ratio():
    measures = _run(
        [
            _AMOUNT,
            _QUANTITY,
            _ratio(
                "Other",
                "CALCULATE(DIVIDE([Sales Amount],[Quantity]), ALL(Other[region]))",
            ),
        ]
    )
    assert not measures["Other"].is_translatable
    assert not any(
        name.startswith("sales_amount") and name.endswith("_all") for name in measures
    )


def test_a_branch_inside_the_ratio_is_outside_the_grammar():
    measures = _run(
        [
            _AMOUNT,
            _QUANTITY,
            _ratio(
                "Branchy",
                "CALCULATE(IF([Quantity] > 0, DIVIDE([Sales Amount],[Quantity])), ALL(Sales[channel]))",
            ),
        ]
    )
    assert not measures["Branchy"].is_translatable
