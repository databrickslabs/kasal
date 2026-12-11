"""Every view the reconciliation is asked to compare ends with a status and, when it is not
compared, a precise reason (reconciliation/view_status.py).

Fakes only: a made-up sales model, no network. The cases are the ones a large real model
showed: a view whose Power BI side has no row (it ended in a bare ``KeyError`` on the
dimension), a view whose rows all have a blank period (it ended with zero cells and no
reason), Power BI measures that raise an error or return text, and a measure Power BI gives
no column for (it ended in "Expected numeric dtype").
"""

from __future__ import annotations

import json
import re

import pandas as pd
import pytest

from src.services.tools.metric_view_utils import reconciliation as recon
from src.services.tools.metric_view_utils.reconciliation import view_status
from src.services.tools.ucmv_reconciliation_tool import UCMVReconciliationTool

_MEASURES = {"revenue": "Revenue", "units": "Units Sold", "margin": "Margin"}


def _mapping(view: str, measures=("revenue", "units")) -> dict:
    return {
        "binding": {
            "ucmv_table": f"cat.sch.{view}",
            "pbi_semantic_model_id": "model-1",
            "pbi_workspace_id": "ws-1",
            "pbi_fact_table": "Fact_Sales",
            "default_dimension": "company",
        },
        "time_dimension": {
            "grain": "month",
            "ucmv": {"mode": "column", "name": "fiscper"},
            "pbi_column": "fiscper",
            "pbi_table": "Dim_Calendar",
        },
        "dimensions": {
            "company": {
                "ucmv_column": "company",
                "pbi_dim_table": "Dim_Company",
                "pbi_dim_column": "company",
            }
        },
        "measures": [
            {"ucmv_measure": m, "pbi_kind": "direct", "pbi_measure": _MEASURES[m]}
            for m in measures
        ],
    }


class _SQL:
    """Metric-view side: the rows of the view the query names (``FROM `cat`.`sch`.`v```)."""

    def __init__(self, rows_by_view):
        self.rows_by_view = rows_by_view

    def execute(self, sql):
        view = re.search(r"FROM `cat`\.`sch`\.`(\w+)`", sql).group(1)
        rows = self.rows_by_view[view]
        if isinstance(rows, BaseException):
            raise rows
        return pd.DataFrame(rows), None


class _PBI:
    """Power BI side. ``rows``: (company, fiscper, {measure: value}); a measure in
    ``errors`` fails any query that holds it (HTTP 400, as the model does); a query whose
    measures are all blank on a row returns no such row (SUMMARIZECOLUMNS)."""

    def __init__(self, rows, errors=()):
        self.rows, self.errors = rows, set(errors)

    def execute(self, model_id, dax):
        if "DISTINCT(" in dax:
            return pd.DataFrame({"Dim_Company[company]": ["C1", "C2"]}), None
        asked = re.findall(r'"(\w+)", \[', dax)
        if self.errors & set(asked):
            body = {"error": {"pbi.error": {"details": [{"detail": {"value": "bad"}}]}}}
            return pd.DataFrame(), "HTTP 400: " + json.dumps(body)
        out = []
        for company, period, values in self.rows:
            picked = {m: values.get(m) for m in asked}
            if all(v is None for v in picked.values()):
                continue
            out.append(
                {
                    "Dim_Company[company]": company,
                    "Dim_Calendar[fiscper]": period,
                    **picked,
                }
            )
        return pd.DataFrame(out), None


def _run(mappings, sql_rows, pbi, **kwargs):
    tool = UCMVReconciliationTool()
    tool._build_sql_executor = lambda *a, **k: _SQL(sql_rows)
    tool._build_pbi_executor = lambda *a, **k: pbi
    return json.loads(
        tool._run(
            mappings_json=json.dumps(mappings),
            warehouse_id="wh",
            dimension_values=["C1", "C2"],
            **kwargs,
        )
    )


def _row(company, period, **values):
    return {"company": company, "period": period, **values}


def test_every_view_asked_for_is_reported_with_a_status_and_a_reason():
    views = [
        "v_ok",
        "v_no_pbi_rows",
        "v_open_period",
        "v_disjoint",
        "v_raises",
        "v_all_error",
    ]
    sql = {
        "v_ok": [_row("C1", "2024001", revenue=10.0, units=2.0)],
        # Only the open period in the view, and Power BI has no row at all.
        "v_no_pbi_rows": [_row("C1", "2999001", revenue=10.0, units=2.0)],
        "v_open_period": [_row("C1", "2999001", revenue=10.0, units=2.0)],
        "v_disjoint": [_row("C9", "2024001", revenue=10.0, units=2.0)],
        "v_raises": KeyError("company"),
        "v_all_error": [_row("C1", "2024001", revenue=10.0, units=2.0)],
    }

    good = _PBI([("C1", "2024001", {"revenue": 10.0, "units": 2.0})])
    routes = {
        "v_ok": good,
        "v_no_pbi_rows": _PBI([("C1", "2024001", {"revenue": None, "units": None})]),
        "v_open_period": _PBI([("C1", "2999001", {"revenue": 10.0, "units": 2.0})]),
        "v_disjoint": good,
        "v_raises": good,
        "v_all_error": _PBI(
            [("C1", "2024001", {"revenue": 1.0, "units": 1.0})],
            errors={"revenue", "units"},
        ),
    }
    tool = UCMVReconciliationTool()
    tool._build_sql_executor = lambda *a, **k: _SQL(sql)
    tool._build_pbi_executor = lambda kwargs, mapping: routes[
        mapping.binding.ucmv_table.split(".")[-1]
    ]
    out = json.loads(
        tool._run(
            mappings_json=json.dumps({v: _mapping(v) for v in views}),
            warehouse_id="wh",
            dimension_values=["C1", "C2"],
        )
    )

    # The invariant: views in = views reported, each with a known status.
    assert set(out["views"]) == set(views)
    assert view_status.unreported(views, out["views"]) == []
    statuses = {v: out["views"][v]["status"] for v in views}
    assert statuses == {
        "v_ok": "compared",
        "v_no_pbi_rows": "not_compared",
        "v_open_period": "not_compared",
        # Rows on one side only are compared cells, and they mismatch.
        "v_disjoint": "compared",
        "v_raises": "not_compared",
        "v_all_error": "not_compared",
    }
    reasons = {v: out["views"][v].get("reason", "") for v in views}
    assert "reason" not in out["views"]["v_ok"]
    assert "Power BI returned no row for Fact_Sales" in reasons["v_no_pbi_rows"]
    assert "is closed" in reasons["v_open_period"]
    assert out["views"]["v_disjoint"]["summary"]["cells_aligned"] == 0
    # A non-message exception keeps its type: a bare "'company'" says nothing.
    assert reasons["v_raises"] == "KeyError: 'company'"
    assert out["views"]["v_raises"]["error"] == "KeyError: 'company'"
    assert reasons["v_all_error"] == "DAX query failed (direct measures): bad"
    assert out["overall"]["views_by_status"] == {"compared": 2, "not_compared": 4}


def test_a_view_with_no_power_bi_row_is_compared_not_a_bare_key_error():
    """Power BI answers no row (every measure blank): the empty frame used to lose its
    columns in the period filter and the merge raised ``KeyError: 'company'``. The view's
    rows are compared against nothing: cells, and a figure."""
    out = _run(
        {"v": _mapping("v")},
        {"v": [_row("C1", "2024001", revenue=4.0, units=None)]},
        _PBI([]),
    )
    view = out["views"]["v"]
    assert view["status"] == "compared"
    assert "error" not in view
    assert view["summary"]["cells_total"] == 2
    # units is blank on both sides; revenue has a value only in the metric view.
    assert view["summary"]["cells_aligned"] == 1


def test_every_measure_left_out_is_the_reason_when_nothing_else_is_compared():
    from src.services.tools.metric_view_utils.reconciliation.runner import PbiRunReport

    mapping = recon.load_mapping_dict(_mapping("v"))
    report = PbiRunReport(errored={"revenue": "bad"}, text_values={"units": 3})
    empty = pd.DataFrame(columns=["company", "period"])
    reason = view_status.zero_cell_reason(empty, empty, mapping, report, "company", [])
    assert reason == (
        "every measure was left out: 1 raise an error in Power BI (first: bad); "
        "1 return text instead of a number in Power BI"
    )


def test_rows_with_a_blank_period_are_compared_as_one_key_on_both_sides():
    """A fact whose rows match no calendar row has only the blank period, in the metric
    view (NULL) and in Power BI (the blank member). It is compared, not dropped."""
    out = _run(
        {"v": _mapping("v")},
        {"v": [_row("C1", None, revenue=10.0, units=2.0)]},
        _PBI([("C1", None, {"revenue": 10.0, "units": 2.0})]),
    )
    view = out["views"]["v"]
    assert view["status"] == "compared"
    assert view["summary"]["cells_total"] == 2
    assert view["summary"]["cells_aligned"] == 2


def test_a_blank_period_only_on_the_metric_view_is_left_out_as_a_period_power_bi_lacks():
    out = _run(
        {"v": _mapping("v")},
        {
            "v": [
                _row("C1", "2024001", revenue=10.0, units=2.0),
                _row("C1", None, revenue=5.0, units=1.0),
            ]
        },
        _PBI([("C1", "2024001", {"revenue": 10.0, "units": 2.0})]),
    )
    view = out["views"]["v"]
    assert view["status"] == "compared"
    assert view["summary"]["cells_aligned"] == view["summary"]["cells_total"] == 2
    assert view["periods_not_in_power_bi"]["first"] == recon.BLANK_PERIOD


def test_a_measure_raising_an_error_in_power_bi_leaves_the_others_compared():
    out = _run(
        {"v": _mapping("v", ("revenue", "units", "margin"))},
        {"v": [_row("C1", "2024001", revenue=10.0, units=2.0, margin=1.0)]},
        _PBI(
            [("C1", "2024001", {"revenue": 10.0, "units": 2.0, "margin": 1.0})],
            errors={"margin"},
        ),
    )
    view = out["views"]["v"]
    assert view["status"] == "compared"
    assert set(view["pbi_error_measures"]) == {"margin"}
    assert set(view["measures"]) == {"revenue", "units"}


def test_a_measure_power_bi_returns_text_for_is_isolated_with_its_reason():
    out = _run(
        {"v": _mapping("v", ("revenue", "units"))},
        {"v": [_row("C1", "2024001", revenue=10.0, units=2.0)]},
        _PBI([("C1", "2024001", {"revenue": 10.0, "units": "N/A"})]),
    )
    view = out["views"]["v"]
    assert view["status"] == "compared"
    assert set(view["measures"]) == {"revenue"}
    assert view["pbi_text_measures"] == {
        "units": "Power BI returns text, not a number, in 1 cell(s)"
    }
    assert view["summary"]["measures_pbi_text"] == 1
    assert out["overall"]["measures_pbi_text"] == 1


def test_a_measure_power_bi_gives_no_column_for_is_blank_not_a_type_error():
    """Error isolation keeps a half whose measures are all blank as "no rows", so that
    measure has no Power BI column at all. The delta used to be object arithmetic and the
    view failed with "Expected numeric dtype, got object instead"."""
    out = _run(
        {"v": _mapping("v", ("revenue", "units", "margin"))},
        {"v": [_row("C1", "2024001", revenue=10.0, units=None, margin=1.0)]},
        _PBI(
            [("C1", "2024001", {"revenue": 10.0, "units": None, "margin": 1.0})],
            errors={"margin"},
        ),
    )
    view = out["views"]["v"]
    assert view["status"] == "compared", view
    assert view["measures"]["units"]["cells_total"] == 1
    assert view["measures"]["revenue"]["pct_aligned"] == 100.0


def test_compare_keeps_its_key_columns_when_one_side_has_no_row():
    mapping = recon.load_mapping_dict(_mapping("v"))
    ucmv = pd.DataFrame([_row("C1", "2024001", revenue=1.0, units=1.0)])
    for empty in (
        pd.DataFrame(columns=["company", "period"]),
        pd.DataFrame(columns=["company", "period", "revenue", "units"]),
    ):
        wide = recon.compare(ucmv, empty, mapping, "company", [])
        assert list(wide.columns[:2]) == ["company", "period"]
        assert len(wide) == 1
        assert wide["revenue_delta"].tolist() == [1.0]


def test_an_empty_power_bi_table_is_named_when_no_dimension_value_is_found():
    class _EmptyFact(_PBI):
        def execute(self, model_id, dax):
            return pd.DataFrame(), None

    tool = UCMVReconciliationTool()
    tool._build_sql_executor = lambda *a, **k: _SQL({"v": []})
    tool._build_pbi_executor = lambda *a, **k: _EmptyFact([])
    out = json.loads(
        tool._run(mappings_json=json.dumps({"v": _mapping("v")}), warehouse_id="wh")
    )
    view = out["views"]["v"]
    assert view["status"] == "not_compared"
    assert view["reason"] == (
        "Could not discover dimension values from PBI: no value of company has a row "
        "of Fact_Sales (the table is empty in the model, or no member reaches it)"
    )


def test_dry_run_views_have_their_own_status():
    out = json.loads(
        UCMVReconciliationTool()._run(
            mappings_json=json.dumps({"v": _mapping("v")}), dry_run=True
        )
    )
    assert out["views"]["v"]["status"] == "dry_run"


@pytest.mark.parametrize(
    "value, key",
    [
        (None, recon.BLANK_PERIOD),
        (float("nan"), recon.BLANK_PERIOD),
        ("None", recon.BLANK_PERIOD),
        ("nan", recon.BLANK_PERIOD),
        ("", recon.BLANK_PERIOD),
        ("2024001", "2024001"),
    ],
)
def test_every_spelling_of_no_period_is_one_key(value, key):
    assert recon.period_key(value) == key
