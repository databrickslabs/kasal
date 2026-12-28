"""Every measure given to the generator is in a view or has a reason.

A made-up model with the shapes that lost measures without a reason on a large real model:

- a measure container (a table with no rows) holding a ratio of two measures of one fact,
  while a second fact has columns of the same names: the column names cannot tell the facts
  apart, the table-qualified references can, so the ratio goes on the first fact's view;
- a selector over two facts on the container, with a fact whose columns are unknown (``SELECT
  *``), which turns off the allocator's cross-fact verdict: the measure stayed on the container,
  which has no view, and was in no view and in no untranslated list;
- a measure on a table that is not in the input at all (a calculation group, another model);
- two Power BI measures whose view names are the same (``Order Total`` / ``Order_Total``):
  the second was dropped as a duplicate of the first;
- a prior-year helper the pipeline adds was counted as a measure of the model.
"""

from __future__ import annotations

import json
from unittest.mock import AsyncMock, patch

import pytest
import yaml

from src.services.tools.metric_view_utils.data_classes import (
    TableInfo,
    TranslationResult,
)
from src.services.tools.metric_view_utils.measure_allocator import (
    VERDICT_KEY,
    reallocate_by_columns,
)
from src.services.tools.metric_view_utils.table_processor import process_table
from src.services.tools.metric_view_utils.unplaced_measures import (
    UNPLACED,
    collect_unplaced,
    unplaced_reason,
)
from src.services.tools.uc_metric_view_generator_tool import UCMetricViewGeneratorTool
from tests.benchmark import offline  # noqa: F401 - puts the pip package on the path
from tests.unit.services.tools.metric_view_utils.table_processor.support import (
    PROCESS_TABLE_CALLBACKS,
    make_context,
    make_table_info,
)

from kasal.sdk.benchmark import build_record  # isort: skip

_NO_REASON = "in no generated view"


def _fact_sql(table: str) -> str:
    return (
        "SELECT order_date, region, SUM(amount) AS amount, SUM(qty) AS qty "
        f"FROM main.shop.{table} GROUP BY order_date, region"
    )


def _measure(name: str, dax: str, home: str) -> dict:
    return {
        "measure_name": name,
        "original_name": name,
        "dax_expression": dax,
        "proposed_allocation": home,
    }


MEASURES = [
    _measure("Order Amount", "SUM(Fact_Orders[amount])", "Fact_Orders"),
    _measure("Order Qty", "SUM(Fact_Orders[qty])", "Fact_Orders"),
    _measure("Return Amount", "SUM(Fact_Returns[amount])", "Fact_Returns"),
    _measure("Wide Rows", "COUNTROWS(Fact_Wide)", "Fact_Wide"),
    # On the measure container: one fact's measures only.
    _measure("Amount per Unit", "DIVIDE([Order Amount], [Order Qty])", "Key Measures"),
    # On the container: a selector over two facts.
    _measure(
        "Amount by Picker",
        'SWITCH(SELECTEDVALUE(Picker[Kind]), "Orders", [Order Amount], '
        '"Returns", [Return Amount])',
        "Key Measures",
    ),
    # On a table the input does not have.
    _measure("Report Title", '"Shop report"', "Calc Group"),
    # Two names, one view name.
    _measure("Order Total", "SUM(Fact_Orders[amount])", "Fact_Orders"),
    _measure("Order_Total", "SUM(Fact_Orders[qty])", "Fact_Orders"),
    # Mixes this year and the prior year: the pipeline adds a helper for the shift.
    _measure(
        "Amount Growth",
        "[Order Amount] - CALCULATE([Order Amount], "
        "SAMEPERIODLASTYEAR(Dim_Calendar[date]))",
        "Fact_Orders",
    ),
]
MQUERY = [
    {
        "table_name": t,
        "transpiled_sql": _fact_sql(t.lower()),
        "validation_passed": "Yes",
    }
    for t in ("Fact_Orders", "Fact_Returns")
] + [
    {
        "table_name": "Fact_Wide",
        "transpiled_sql": "SELECT * FROM main.shop.wide",
        "validation_passed": "Yes",
    },
    {
        "table_name": "Dim_Calendar",
        "transpiled_sql": "SELECT date, year FROM main.shop.calendar",
        "validation_passed": "Yes",
    },
]
RELATIONSHIPS = [
    {
        "from_table": fact,
        "from_column": "order_date",
        "to_table": "Dim_Calendar",
        "to_column": "date",
        "from_cardinality": "Many",
        "to_cardinality": "One",
        "is_active": True,
    }
    for fact in ("Fact_Orders", "Fact_Returns")
]


@pytest.fixture(scope="module")
def answer() -> dict:
    with patch.object(
        UCMetricViewGeneratorTool, "_save_dax_to_conversion_history", AsyncMock()
    ):
        raw = UCMetricViewGeneratorTool()._run(
            measures_json=json.dumps(MEASURES),
            mquery_json=json.dumps(MQUERY),
            relationships_json=json.dumps(RELATIONSHIPS),
            config_json="{}",
            catalog="main",
            schema_name="shop",
            use_llm_fallback=False,
        )
    return json.loads(raw)


def _view_measures(answer: dict, table: str) -> set[str]:
    parsed = yaml.safe_load(answer["yaml"][table]) or {}
    return {m["name"] for m in parsed.get("measures", [])}


def _item(answer: dict, name: str) -> dict:
    items = [i for i in answer["untranslatable_items"] if i["original_name"] == name]
    assert items, f"{name} is in no untranslated item"
    return items[0]


def test_a_ratio_on_a_measure_container_goes_on_the_fact_it_reads(answer):
    assert "amount_per_unit" in _view_measures(answer, "Fact_Orders")
    moved = (
        answer["limitations"]["measure_allocation"]["rescued"]
        + answer["limitations"]["measure_allocation"]["rehomed"]
    )
    assert any(m["measure"] == "Amount per Unit" for m in moved)


def test_a_selector_over_two_facts_is_reported_with_its_facts(answer):
    item = _item(answer, "Amount by Picker")
    assert item["category"] == UNPLACED
    assert item["table_key"] == "Key Measures"
    assert "Fact_Orders" in item["skip_reason"]
    assert "Fact_Returns" in item["skip_reason"]


def test_a_measure_on_a_table_not_in_the_input_is_reported(answer):
    item = _item(answer, "Report Title")
    assert item["category"] == UNPLACED
    assert "Calc Group" in item["skip_reason"]
    assert answer["limitations"]["measures_on_no_view"]["Calc Group"] == 1


def test_two_measures_with_one_view_name_are_both_in_the_view(answer):
    rows = {
        r["original_name"]: r["measure_name"]
        for r in answer["resolved_measures_by_table"]["Fact_Orders"]
    }
    assert {"Order Total", "Order_Total"} <= set(rows)
    assert rows["Order Total"] != rows["Order_Total"]
    assert {rows["Order Total"], rows["Order_Total"]} <= _view_measures(
        answer, "Fact_Orders"
    )


def test_a_prior_year_helper_is_not_a_measure_in_scope(answer):
    given = {m["original_name"] for m in MEASURES}
    in_scope = {m["original_name"] for m in answer["measures_with_dax"]}
    assert in_scope == given


def test_every_measure_is_in_a_view_or_has_a_reason(answer):
    record = build_record(model="made_up", date="2026-12-10", generator=answer)
    assert record.measures_in_scope == len(MEASURES)
    assert record.translated + record.untranslated == record.measures_in_scope
    silent = [m.name for m in record.measures if m.reason.startswith(_NO_REASON)]
    assert silent == []


# ── The pieces on their own ──────────────────────────────────────────────────


def _info(name: str, columns: list[str], source: str = "main.shop.t") -> TableInfo:
    return TableInfo(
        table_name=name,
        source_table=source,
        aggregate_columns=[{"name": c, "source_col": c} for c in columns],
        group_by_columns=["region"],
        calculated_columns=[],
        is_fact=bool(source),
        full_sql="",
    )


def test_the_allocator_uses_the_qualified_references_for_a_container():
    tables = {
        "Orders": _info("Orders", ["amount", "qty"]),
        "Returns": _info("Returns", ["amount", "qty"]),
    }
    mapping = [
        _measure("A", "SUM(Orders[amount])", "Orders"),
        _measure("Q", "SUM(Orders[qty])", "Orders"),
        _measure("Ratio", "DIVIDE([A], [Q])", "Holder"),
    ]
    report = reallocate_by_columns(mapping, tables)
    assert mapping[2]["proposed_allocation"] == "Orders"
    assert report["rehomed"][0]["basis"].startswith("every table-qualified")


def test_the_allocator_keeps_its_verdict_when_it_moves_nothing():
    tables = {
        "Orders": _info("Orders", ["amount"]),
        "Returns": _info("Returns", ["amount"]),
        "Wide": _info("Wide", []),  # SELECT *: unknown columns
    }
    mapping = [
        _measure("A", "SUM(Orders[amount])", "Orders"),
        _measure("R", "SUM(Returns[amount])", "Returns"),
        _measure("W", "COUNTROWS(Wide)", "Wide"),
        _measure("Both", "[A] + [R]", "Holder"),
    ]
    reallocate_by_columns(mapping, tables)
    both = mapping[3]
    assert both["proposed_allocation"] == "Holder"
    assert both[VERDICT_KEY]["facts"] == ["Orders", "Returns"]
    reason = unplaced_reason(both, "Holder", tables, {})
    assert "Orders, Returns" in reason and "Holder" in reason


class _Translator:
    def translate(self, row, table):
        raise RuntimeError("no translator here")


def test_collect_unplaced_skips_placed_measures_and_helpers():
    groups = {
        "Holder": [
            _measure("Lost", "0", "Holder"),
            {**_measure("Lost PY", "0", "Holder"), "_prior_year_helper_of": "Lost"},
        ],
        "__unassigned__": [_measure("Nowhere", "1", "__unassigned__")],
    }
    found = collect_unplaced(groups, {}, {}, {"Nowhere": "Planning"}, _Translator())
    by_name = {m.original_name: (table, m) for table, m in found}
    assert set(by_name) == {"Lost", "Nowhere"}
    assert "Holder is not a table of the input" in by_name["Lost"][1].skip_reason
    assert "reads Planning" in by_name["Nowhere"][1].skip_reason


class _IdentityTranslator:
    """Translates every measure to one expression over itself."""

    filter_sets: dict = {}

    def __getattr__(self, name):
        return lambda *args, **kwargs: None

    def translate(self, row, table, **kwargs):
        return TranslationResult(
            measure_name=row["measure_name"],
            original_name=row["original_name"],
            sql_expr="SUM(source.amount) / NULLIF(SUM(source.amount), 0)",
            is_translatable=True,
            skip_reason="",
            dax_expression=row["dax_expression"],
            confidence="high",
            category="single_table",
        )


def test_a_translation_that_is_one_expression_over_itself_is_reported():
    switch = {"fact_test": [{"name": "other", "raw_expr": "SUM(source.amount)"}]}
    ctx = make_context(
        translator=_IdentityTranslator(), config={"switch_decompositions": switch}
    )
    row = {
        "measure_name": "share",
        "original_name": "Share",
        "dax_expression": "DIVIDE(SUM(f[amount]), SUM(f[amount]))",
    }
    spec = process_table(
        "fact_test", make_table_info(), [row], ctx, **PROCESS_TABLE_CALLBACKS
    )
    assert "share" not in {m.measure_name for m in spec.measures}
    reasons = {m.original_name: m.skip_reason for m in spec.untranslatable}
    assert "ratio of one expression to itself" in reasons["Share"]
