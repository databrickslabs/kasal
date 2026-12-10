"""A combined multi-fact view with calendar rows, and the guards that keep a combined view
deployable (``multi_fact_views`` with ``calendar_rows: calendar``).

The made-up model of ``multi_fact_model`` (Orders and Shipments share Calendar and Company)
with prior-year measures on both facts, so every view orders a window by the calendar and
gets calendar rows. Found on a large model: the combined view's measures read
``source._kasal_fact_row``, which its rebuilt source did not have, and a measure reference
config generation could not resolve put its note ("TODO: fill SQL expression") into a
measure. The combined view is executed on SQLite and compared with values by hand.
"""

from __future__ import annotations

import re
from typing import Any

import pytest
import yaml

from tests.unit.services.tools.metric_view_utils import multi_fact_model as model
from tests.unit.services.tools.metric_view_utils.test_multi_fact_views import (
    _connect,
    _local,
    _query,
)

VIEW = "multi_fact_orders_shipments"
EXTRA = [
    (
        "Order Amount PY",
        "CALCULATE([Order Amount], SAMEPERIODLASTYEAR(Calendar[date]))",
        "Orders",
    ),
    (
        "Shipped Qty PY",
        "CALCULATE([Shipped Qty], SAMEPERIODLASTYEAR(Calendar[date]))",
        "Shipments",
    ),
    ("Net PY", "[Order Amount PY] - [Shipped Qty PY]", "Orders"),
    ("Order Rows", "COUNTROWS(Orders)", "Orders"),
    ("Rows per Shipped", "DIVIDE([Order Rows], [Shipped Qty])", "Orders"),
    # No rule translates it; config generation wrote a note for it, not SQL.
    ("Odd Cost", "PERCENTILEX.INC(Shipments, Shipments[cost] * 2, 0.5)", "Shipments"),
    (
        "Odd Pick",
        'SWITCH(SELECTEDVALUE(KPI_Selector[kpi]), "Orders", [Order Amount], '
        '"Odd", CALCULATE([Odd Cost], Shipments[cost] > 1))',
        "Orders",
    ),
]
NOTE = {"base_expr": "TODO: fill SQL expression", "base_filters": []}
CONFIG = {
    "multi_fact_views": "conformed",
    "calendar_rows": "calendar",
    "measure_resolutions": {"Odd Cost": NOTE},
}


def _generate(**extra: Any) -> dict[str, Any]:
    return model.generate({**CONFIG, **extra}, measures_in=model.MEASURES + EXTRA)


@pytest.fixture(scope="module")
def answer() -> dict[str, Any]:
    return _generate()


@pytest.fixture(scope="module")
def view(answer: dict[str, Any]) -> dict[str, Any]:
    return yaml.safe_load(answer["yaml"][VIEW])


def _source_columns(view: dict[str, Any]) -> set[str]:
    """The columns the view's source has, as SQLite runs it."""
    cursor = _connect().execute(f"SELECT * FROM ({_local(view['source'])}) LIMIT 0")
    return {d[0].lower() for d in cursor.description}


def _read_columns(view: dict[str, Any]) -> set[str]:
    """Every ``source.<col>`` the view's measures, dimensions and joins read, and the bare
    marker columns a FILTER reads."""
    texts = [m["expr"] for m in view["measures"]]
    texts += [d["expr"] for d in view["dimensions"]]
    texts += [j["on"] for j in view.get("joins") or []]
    cols: set[str] = set()
    for text in texts:
        cols |= {c.lower() for c in re.findall(r"\bsource\.`?(\w+)`?", text)}
        cols |= {c.lower() for c in re.findall(r"\b(_?kasal_fact(?:_row)?)\b", text)}
    return cols


def test_the_combined_view_has_calendar_rows(answer: dict[str, Any]) -> None:
    report = {r["view"]: r for r in answer["limitations"]["calendar_rows"]}
    assert report[VIEW]["status"] == "calendar rows added"
    assert report["Orders"]["status"] == "calendar rows added"


def test_every_column_the_combined_view_reads_is_in_its_source(
    view: dict[str, Any],
) -> None:
    missing = _read_columns(view) - _source_columns(view)
    assert not missing
    assert "_kasal_fact_row" in _source_columns(view)


def test_in_read_mode_every_column_is_in_the_source_as_well() -> None:
    read = yaml.safe_load(_generate(read_from_source_layer=True)["yaml"][VIEW])
    source = read["source"]
    assert "_kasal_fact_row" in source and "src_orders" in source
    on = {j["name"]: j["on"] for j in read["joins"]}
    assert on["calendar"] == "source._kasal_calendar_key = calendar.date"


def test_no_view_carries_a_placeholder(answer: dict[str, Any]) -> None:
    for key, text in answer["yaml"].items():
        assert "TODO" not in text, key
        assert "UNRESOLVED" not in text, key


def test_the_measure_that_read_the_note_is_a_gap_with_its_reason(
    view: dict[str, Any], answer: dict[str, Any]
) -> None:
    assert "odd_pick" not in {m["name"] for m in view["measures"]}
    untranslated = answer["limitations"]["multi_fact_views"]["views"][VIEW][
        "untranslated"
    ]
    assert untranslated["Odd Pick"]


ORDERS, SHIPMENTS = model.ROWS["orders"], model.ROWS["shipments"]


@pytest.mark.parametrize(
    ("measure", "expected"),
    [
        ("order_amount", sum(r[4] for r in ORDERS)),
        ("shipped_qty", sum(r[2] for r in SHIPMENTS)),
        # COUNT(*): a calendar row counted as a row of Orders would show here.
        ("order_rows", len(ORDERS)),
        ("fill_rate", sum(r[2] for r in SHIPMENTS) / sum(r[5] for r in ORDERS)),
        ("rows_per_shipped", len(ORDERS) / sum(r[2] for r in SHIPMENTS)),
    ],
)
def test_grand_totals_equal_power_bi(
    view: dict[str, Any], measure: str, expected: float
) -> None:
    assert _query(view, measure, [])[()] == pytest.approx(expected)


def test_by_company_the_calendar_rows_are_one_empty_group_only(
    view: dict[str, Any],
) -> None:
    got = _query(view, "order_amount", ["company_code"])
    expected = {(c,): sum(r[4] for r in ORDERS if r[1] == c) for c in ("C1", "C2")}
    assert {k: v for k, v in got.items() if k != (None,)} == pytest.approx(expected)
    assert got.get((None,)) is None
