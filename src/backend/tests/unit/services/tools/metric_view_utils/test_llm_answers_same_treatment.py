"""An LLM answer gets the treatment a rule's SQL gets: the removal of filter context becomes a
``range: all`` window, the division is NULL-guarded, and a removal the answer keeps is refused.

Synthetic DAX and a one-table view, with a fake model endpoint (the pattern of
``test_llm_eligibility_order.py``). The DAX is the input for both paths: the window comes from the
DAX, not from what the model wrote.
"""

from __future__ import annotations

import json
import re
from unittest.mock import patch

from src.services.tools.metric_view_utils import context_removal, dax_llm_fallback
from src.services.tools.metric_view_utils.mquery_parser import MQueryParser
from src.services.tools.metric_view_utils.pipeline import MetricViewPipeline

_MQUERY = [
    {
        "table_name": "Sales",
        "transpiled_sql": (
            "SELECT channel, product_id, SUM(quantity) AS quantity, "
            "SUM(sales_amount) AS sales_amount FROM cat.sch.sales "
            "GROUP BY channel, product_id"
        ),
        "validation_passed": "Yes",
    }
]

_SALES = ("Sales Amount", "SUM(Sales[sales_amount])")
_QTY = ("Qty", "SUM(Sales[quantity])")


def _measure(name: str, dax: str) -> dict:
    return {
        "measure_name": name,
        "original_name": name,
        "dax_expression": dax,
        "proposed_allocation": "Sales",
    }


class _Endpoint:
    """The model endpoint: answers each measure it is asked about from a table."""

    def __init__(self, answers: dict[str, str]):
        self.answers = answers
        self.asked: list[str] = []

    async def __call__(self, prompt, system_prompt, model, max_tokens=2000):
        names = re.findall(r"name: (.+)", prompt)
        self.asked.extend(names)
        body = []
        for name in names:
            sql = self.answers.get(name)
            body.append(
                {
                    "measure_name": name,
                    "success": sql is not None,
                    "sql_expr": sql,
                    "dax_class": "filtered",
                    "confidence": "high",
                    "explanation": "",
                    "error": None if sql else "not for this test",
                }
            )
        return {"content": json.dumps(body), "usage": {}}


def _run(measures: list[tuple[str, str]], answers: dict[str, str], llm: bool = True):
    mapping = [_measure(*m) for m in [_SALES, _QTY, *measures]]
    endpoint = _Endpoint(answers)
    pipeline = MetricViewPipeline(
        mapping=mapping,
        mquery_tables=MQueryParser().parse_json(_MQUERY),
        config={},
        llm_config={"use_llm_fallback": True} if llm else None,
    )
    with patch.object(dax_llm_fallback, "_call_llm", endpoint):
        spec = pipeline.run()["Sales"]
    by_name = {m.original_name: m for m in [*spec.measures, *spec.untranslatable]}
    return by_name, endpoint


ALL_CHANNELS = ("All Channels", "CALCULATE([Sales Amount], ALL(Sales[channel]))")
ALL_PRODUCTS = (
    "All Products",
    "CALCULATE([Sales Amount], REMOVEFILTERS(Sales[product_id]))",
)


def test_a_llm_answer_for_a_removal_gets_the_window_the_rule_gets():
    rule_side, _ = _run([ALL_CHANNELS], {}, llm=False)
    # The rule translates the same shape: the window over the view's channel dimension.
    assert rule_side["All Channels"].window_spec == [
        {"order": "channel", "range": "all"}
    ]
    llm_side, endpoint = _run(
        [ALL_CHANNELS], {"All Channels": "SUM(source.sales_amount)"}
    )
    assert "All Channels" in endpoint.asked
    measure = llm_side["All Channels"]
    assert measure.is_translatable and measure.category == "llm_translated"
    assert measure.sql_expr == "SUM(source.sales_amount)"
    assert measure.window_spec == [{"order": "channel", "range": "all"}]


def test_a_removal_over_a_column_the_view_does_not_read_keeps_the_own_value():
    # ALL over a column the view has no dimension for: a query cannot filter on it, so the
    # removal changes nothing and the measure is its own aggregate (as a rule's is).
    llm_side, _ = _run(
        [("All Units", "CALCULATE([Sales Amount], ALL(Sales[sales_amount]))")],
        {"All Units": "SUM(source.sales_amount)"},
    )
    measure = llm_side["All Units"]
    assert measure.is_translatable
    assert measure.window_spec is None


def test_a_llm_answer_that_keeps_a_filter_on_the_removed_column_is_refused():
    answer = "SUM(source.sales_amount) FILTER (WHERE channel = 'Online')"
    llm_side, _ = _run([ALL_CHANNELS], {"All Channels": answer})
    measure = llm_side["All Channels"]
    assert not measure.is_translatable
    assert "keeps a filter on channel" in measure.skip_reason


def test_a_removal_the_answer_keeps_a_row_filter_of_is_windowed_and_filtered():
    dax = (
        "CALCULATE([Sales Amount], ALL(Sales[channel]), Sales[quantity] >= 10)"
    )
    llm_side, _ = _run(
        [("Big Orders", dax)],
        {"Big Orders": "SUM(source.sales_amount) FILTER (WHERE source.quantity >= 10)"},
    )
    measure = llm_side["Big Orders"]
    assert measure.is_translatable
    assert measure.sql_expr == "SUM(source.sales_amount) FILTER (WHERE source.quantity >= 10)"
    assert measure.window_spec == [{"order": "channel", "range": "all"}]


def test_a_removal_inside_a_larger_expression_is_not_derived_for_the_llm():
    # The removal is not the whole measure: its window is not derived, so the answer that drops
    # the removed filter is refused by the sanitizer, as before.
    dax = "CALCULATE([Sales Amount], ALL(Sales[channel])) / 2"
    assert context_removal.whole_dax_removal(dax) == []
    llm_side, _ = _run([("Half All", dax)], {"Half All": "SUM(source.sales_amount) / 2"})
    assert not llm_side["Half All"].is_translatable


def test_whole_dax_removal_reads_the_targets_of_the_outer_calculate():
    targets = context_removal.whole_dax_removal(
        "CALCULATE([Sales Amount], ALL(Sales[channel]), REMOVEFILTERS('Calendar'[Date].[Month]))"
    )
    assert targets == [
        {"table": "Sales", "column": "channel"},
        {"table": "Calendar", "column": "Date", "level": "Month"},
    ]
    assert context_removal.whole_dax_removal("SUM(Sales[sales_amount])") == []
    assert context_removal.whole_dax_removal("CALCULATE([A], ALLSELECTED(Sales))") == []


def test_an_llm_division_is_null_guarded_as_a_rules_division_is():
    # No removal in this DAX, and the rules leave it: the answer divides raw.
    dax = "SUM(Sales[sales_amount]) / SUM(Sales[quantity]) + 1"
    llm_side, _ = _run(
        [("Ratio Plus", dax)],
        {"Ratio Plus": "SUM(source.sales_amount) / SUM(source.quantity) + 1"},
    )
    measure = llm_side["Ratio Plus"]
    assert measure.is_translatable
    assert measure.sql_expr == (
        "SUM(source.sales_amount) / NULLIF(SUM(source.quantity), 0) + 1"
    )


def test_a_replacing_filter_on_a_joined_dimension_the_view_exposes_gets_its_window():
    # The LLM's SQL for CALCULATE([Sales Amount], Product[category] = "Bikes") with the view
    # exposing product.category: replacing_windows judges the DAX, whoever wrote the SQL.
    from src.services.tools.metric_view_utils.data_classes import (
        MetricViewSpec,
        TranslationResult,
    )

    measure = TranslationResult(
        measure_name="bike_sales",
        original_name="Bike Sales",
        sql_expr="SUM(source.sales_amount) FILTER (WHERE product.category = 'Bikes')",
        is_translatable=True,
        skip_reason="",
        dax_expression="CALCULATE([Sales Amount], Product[category] = \"Bikes\")",
        confidence="high",
        category="llm_translated",
    )
    spec = MetricViewSpec(
        fact_table_key="Sales",
        source_table="cat.sch.sales",
        view_name="sales_view",
        comment="",
        joins=[{"name": "product", "source": "cat.sch.product", "on": "x"}],
        dimensions=[{"name": "category", "expr": "product.category"}],
        measures=[measure],
        untranslatable=[],
    )
    assert context_removal.replacing_windows({"Sales": spec}) == {"Sales": ["bike_sales"]}
    assert measure.window_spec == [{"order": "category", "range": "all"}]
