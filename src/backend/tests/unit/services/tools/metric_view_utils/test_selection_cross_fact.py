"""A selection measure is translated on a view only when everything it reads is that view's.

The defect this pins: ``SWITCH(SELECTEDVALUE(Picker[Kind]), "Orders", [Order Amount],
"Returns", [Return Amount])`` on a measure container was moved to the first fact it read
(Fact_Orders), and its Returns branch, ``SUM(Fact_Returns[amount])``, was translated against
Fact_Orders' source by the column name: ``CASE picker_kind WHEN 'Orders' THEN
SUM(source.amount) WHEN 'Returns' THEN SUM(source.amount) END``. A silently wrong value.

Both facts have a column ``amount``, so only the facts the measure reads tell the branches
apart. Every check here reads the generated YAML: no view may hold a selection measure (or
a CASE branch) that reads a measure or column of another fact.
"""

from __future__ import annotations

import json
from unittest.mock import AsyncMock, patch

import pytest
import yaml

from src.services.tools.metric_view_utils.slicer_parameters import (
    SlicerScope,
    plan_view,
)
from src.services.tools.metric_view_utils.slicer_selection_rows import (
    facts_read,
    rehome_candidates,
)
from src.services.tools.uc_metric_view_generator_tool import UCMetricViewGeneratorTool


def _measure(name: str, dax: str, home: str) -> dict:
    return {
        "measure_name": name,
        "original_name": name,
        "dax_expression": dax,
        "proposed_allocation": home,
    }


def _picker(name: str, orders: str, returns: str, home: str) -> dict:
    return _measure(
        name,
        f'SWITCH(SELECTEDVALUE(Picker[Kind]), "Orders", {orders}, "Returns", {returns})',
        home,
    )


BASE = [
    _measure("Order Amount", "SUM(Fact_Orders[amount])", "Fact_Orders"),
    _measure("Order Qty", "SUM(Fact_Orders[qty])", "Fact_Orders"),
    _measure("Return Amount", "SUM(Fact_Returns[amount])", "Fact_Returns"),
    _measure("Return Twice", "[Return Amount] * 2", "Key Measures"),
]
CROSS = [
    # On the container, over two facts' measures.
    _picker("Picker Held", "[Order Amount]", "[Return Amount]", "Key Measures"),
    # On a fact, a branch is a measure of the other fact.
    _picker("Picker On Orders", "[Order Amount]", "[Return Amount]", "Fact_Orders"),
    # On a fact, a branch reads the other fact's column inline.
    _picker(
        "Picker Inline", "[Order Amount]", "SUM(Fact_Returns[amount])", "Fact_Orders"
    ),
    # On a fact, a branch reaches the other fact through a container measure.
    _picker("Picker Nested", "[Order Amount]", "[Return Twice]", "Fact_Orders"),
    # A switch on the query's filters whose branch is the other fact's measure.
    _measure(
        "Scoped Pick",
        "IF(ISINSCOPE(Dim_Calendar[year]), [Return Amount], [Order Amount])",
        "Fact_Orders",
    ),
]
# Arithmetic over a translated picker and the other fact's measure (resolve_dependents).
DEPENDENT = _measure(
    "Picker Plus Returns", "[Picker Orders Only] + [Return Amount]", "Fact_Orders"
)
SAME = [
    # Every branch is Fact_Orders': this one is translated.
    _picker("Picker Orders Only", "[Order Amount]", "[Order Qty]", "Key Measures"),
]
MEASURES = BASE + CROSS + SAME + [DEPENDENT]
MQUERY = [
    {
        "table_name": t,
        "transpiled_sql": (
            "SELECT order_date, SUM(amount) AS amount, SUM(qty) AS qty "
            f"FROM main.shop.{t.lower()} GROUP BY order_date"
        ),
        "validation_passed": "Yes",
    }
    for t in ("Fact_Orders", "Fact_Returns")
] + [
    {
        "table_name": "Dim_Calendar",
        "transpiled_sql": "SELECT date, year FROM main.shop.calendar",
        "validation_passed": "Yes",
    }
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


def _views(answer: dict) -> dict[str, list[dict]]:
    return {
        table: (yaml.safe_load(text) or {}).get("measures", [])
        for table, text in answer["yaml"].items()
    }


def _view_names(answer: dict) -> dict[str, set[str]]:
    """Power BI names translated per view (``resolved_measures_by_table``)."""
    return {
        table: {str(r.get("original_name")) for r in rows}
        for table, rows in (answer.get("resolved_measures_by_table") or {}).items()
    }


def _items(answer: dict, name: str) -> list[dict]:
    return [i for i in answer["untranslatable_items"] if i["original_name"] == name]


def test_no_view_has_a_case_over_another_facts_measure(answer):
    """The defect itself: a CASE over the picker in a view whose branches read the other
    fact. Only the picker whose branches are all Fact_Orders' has a CASE at all."""
    cases = {
        (table, m["name"])
        for table, measures in _views(answer).items()
        for m in measures
        if "CASE picker_kind" in str(m.get("expr", ""))
    }
    assert cases == {("Fact_Orders", "picker_orders_only")}


@pytest.mark.parametrize("name", [m["original_name"] for m in CROSS])
def test_a_selection_measure_over_two_facts_is_in_no_view(answer, name):
    for table, names in _view_names(answer).items():
        assert name not in names, f"{name} translated on {table}"
    items = _items(answer, name)
    assert items, f"{name} is in no untranslated item"
    reasons = " ".join(i["skip_reason"] for i in items)
    assert "Fact_Returns" in reasons


def test_a_dependent_of_a_picker_does_not_compose_another_facts_measure(answer):
    """``resolve_dependents`` composes only measures of the view: [Return Amount] is not one."""
    for table, names in _view_names(answer).items():
        assert DEPENDENT["original_name"] not in names, f"translated on {table}"
    assert _items(answer, DEPENDENT["original_name"])


def test_a_selection_measure_over_one_fact_is_still_translated(answer):
    measures = {m["name"]: m["expr"] for m in _views(answer)["Fact_Orders"]}
    expr = measures["picker_orders_only"]
    assert "WHEN 'Orders' THEN SUM(source.amount)" in expr
    assert "WHEN 'Returns' THEN SUM(source.qty)" in expr


# ── The pieces on their own ──────────────────────────────────────────────────

_FACTS = {"Fact_Orders", "Fact_Returns"}


def _by_name(rows: list[dict]) -> dict[str, dict]:
    return {r["original_name"]: r for r in rows}


def test_facts_read_follows_measure_references():
    rows = _by_name(BASE)
    assert facts_read("[Return Twice]", rows, _FACTS) == {"Fact_Returns"}
    assert facts_read("[Order Amount] + [Return Twice]", rows, _FACTS) == _FACTS
    assert facts_read("SUM(Fact_Orders[amount])", rows, _FACTS) == {"Fact_Orders"}


def test_a_held_selector_moves_only_to_its_one_fact():
    rows = [dict(r) for r in BASE + CROSS[:1] + SAME]
    moved = rehome_candidates(rows, _FACTS, {"Fact_Orders", "Fact_Returns", "Dim"})
    assert moved == {"Picker Orders Only": "Fact_Orders"}
    assert _by_name(rows)["Picker Held"]["proposed_allocation"] == "Key Measures"


def test_the_plan_declines_a_measure_that_reads_another_fact():
    rows = [dict(r) for r in BASE + CROSS + SAME]
    plan = plan_view(
        "Fact_Orders",
        [r for r in rows if r["proposed_allocation"] == "Fact_Orders"],
        rows,
        SlicerScope(
            connected={"Fact_Orders", "Fact_Returns", "Dim_Calendar"},
            taken_names=set(),
            llm_enabled=False,
            trivial_only=False,
            fact_keys=_FACTS,
        ),
    )
    for name in ("Picker On Orders", "Picker Inline", "Picker Nested"):
        assert name not in plan.candidates
        assert "Fact_Returns" in plan.declined[name]
