"""A share of a total, ``DIVIDE([M], CALCULATE([M], ALL(Dim[col])))``, is the ratio of M and a
range-all helper of M over the dimension (``share_of_total.py``). Synthetic DAX and a one-table view.
"""

from __future__ import annotations

import json
from unittest.mock import patch

from src.services.tools.metric_view_utils import dax_llm_fallback, share_of_total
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

_BASE = {"measure_name": "Sales Amount", "original_name": "Sales Amount",
         "dax_expression": "SUM(Sales[sales_amount])", "proposed_allocation": "Sales"}
_SHARE = {"measure_name": "Channel Share", "original_name": "Channel Share",
          "dax_expression": "DIVIDE([Sales Amount], CALCULATE([Sales Amount], ALL(Sales[channel])))",
          "proposed_allocation": "Sales"}


class _Declines:
    """The model declines every measure it is asked about."""

    async def __call__(self, prompt, system_prompt, model, max_tokens=2000):
        import re

        names = re.findall(r"name: (.+)", prompt)
        body = [{"measure_name": n, "success": False, "sql_expr": None, "dax_class": "architecture_change",
                 "confidence": "low", "explanation": "", "error": "declined"} for n in names]
        return {"content": json.dumps(body), "usage": {}}


def _run(mapping: list[dict], llm: bool):
    pipeline = MetricViewPipeline(
        mapping=[dict(m) for m in mapping],
        mquery_tables=MQueryParser().parse_json(_MQUERY),
        config={},
        llm_config={"use_llm_fallback": True} if llm else None,
    )
    with patch.object(dax_llm_fallback, "_call_llm", _Declines()):
        spec = pipeline.run()["Sales"]
    return {m.original_name: m for m in [*spec.measures, *spec.untranslatable]}


def test_a_share_of_a_total_is_the_ratio_of_the_measure_and_its_range_all_helper():
    measures = _run([_BASE, _SHARE], llm=False)
    share = measures["Channel Share"]
    assert share.is_translatable and share.category == "share_of_total"
    assert share.sql_expr == "MEASURE(sales_amount) / NULLIF(MEASURE(sales_amount_all), 0)"
    helper = measures["sales_amount (all)"]
    assert helper.is_translatable
    assert helper.sql_expr == "SUM(COALESCE(source.sales_amount, 0))"
    assert helper.window_spec == [{"order": "channel", "range": "all"}]
    assert helper.helper_of == "Channel Share"


def test_the_share_is_found_after_the_model_declines_it():
    measures = _run([_BASE, _SHARE], llm=True)
    assert measures["Channel Share"].sql_expr.startswith("MEASURE(sales_amount) / NULLIF(")


def test_a_removal_over_a_column_the_view_does_not_read_is_not_a_share():
    dax = "DIVIDE([Sales Amount], CALCULATE([Sales Amount], ALL(Sales[sales_amount])))"
    measures = _run([_BASE, {**_SHARE, "measure_name": "X", "original_name": "X", "dax_expression": dax}], llm=False)
    assert not measures["X"].is_translatable
    assert "Sales (all)" not in measures


def test_a_share_with_a_filter_left_in_the_denominator_is_not_recognised():
    dax = (
        "DIVIDE([Sales Amount], CALCULATE([Sales Amount], ALL(Sales[channel]), Sales[quantity] > 1))"
    )
    assert share_of_total.share_parts(dax) is None
    assert share_of_total.share_parts(
        "DIVIDE([Sales Amount], CALCULATE([Other], ALL(Sales[channel])))"
    ) is None
    assert share_of_total.share_parts(
        "DIVIDE([Sales Amount], CALCULATE([Sales Amount], ALL(Sales[channel])))"
    ) == ("Sales Amount", [{"table": "Sales", "column": "channel"}])
