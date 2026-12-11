"""Per-view reconciliation status over a whole verify-numbers run, and mappings built
from the deployed YAML's own dimension names and joins.

Made-up sales model; fakes for the generator, deployer and reconciler; no network.
"""

from __future__ import annotations

import json

from src.services.tools.metric_view_utils.reconciliation import run_reconciliation_loop
from src.services.tools.metric_view_utils.reconciliation.mapping_assembly import (
    assemble_mappings,
    mapping_fits_view,
    view_aliases,
)
from src.services.tools.metric_view_utils.reconciliation.view_status import (
    run_statuses,
)
from src.services.tools.ucmv_iterative_recon import run_iterative_ucmv_generation

_SALES_YAML = """
version: 1.1
source: cat.sch.src_fact_sales
joins:
  - name: dim_calendar
    source: cat.sch.src_dim_calendar
    "on": source.date_key = dim_calendar.date_id
  - name: dim_company
    source: cat.sch.src_dim_company
    "on": source.company_id = TRY_CAST(dim_company.company_id AS INT)
dimensions:
  - name: company_id
    expr: dim_company.company_id
  - name: company_name
    expr: dim_company.company_name
  - name: fiscper
    expr: dim_calendar.fiscper
measures:
  - name: revenue
    expr: SUM(source.amount)
"""
_CALENDAR_YAML = """
version: 1.1
source: cat.sch.src_dim_calendar
dimensions:
  - name: date_id
    expr: source.date_id
measures:
  - name: first_day
    expr: MIN(source.date_id)
"""
_JOIN_KEY_MAP = {
    "Dim_Company": {"alias": "dim_company"},
    "Dim_Calendar": {"alias": "dim_calendar"},
}
_RESOLVED = {
    "Fact_Sales": [
        {"measure_name": "revenue", "original_name": "Revenue", "dax_expression": "x"}
    ],
    "Fact_Stock": [
        {"measure_name": "revenue", "original_name": "Stock", "dax_expression": "x"}
    ],
    "Fact_Plan": [
        {"measure_name": "revenue", "original_name": "Plan", "dax_expression": "x"}
    ],
}


def test_a_join_key_dimension_read_through_the_join_is_mapped_by_its_yaml_name():
    """``company_id`` reads the dimension table's key through the join (with a cast on the
    join): the compared dimension is the YAML's own name, grouped by Dim_Company in Power
    BI, and the period is the calendar's ``fiscper`` reached through ``date_key``."""
    mappings, gaps = assemble_mappings(
        {"Fact_Sales": _SALES_YAML},
        _RESOLVED,
        {"Fact_Sales": "cat.sch.fact_sales"},
        _JOIN_KEY_MAP,
        {"dataset_id": "m", "workspace_id": "w"},
    )
    assert gaps == {}
    mapping = mappings["Fact_Sales"]
    assert mapping["binding"]["default_dimension"] == "company_id"
    assert mapping["dimensions"]["company_id"] == {
        "ucmv_column": "company_id",
        "pbi_dim_table": "Dim_Company",
        "pbi_dim_column": "company_id",
    }
    assert mapping["time_dimension"]["pbi_table"] == "Dim_Calendar"
    assert mapping["time_dimension"]["ucmv"]["name"] == "fiscper"


def test_two_tables_sharing_an_alias_are_told_apart_by_the_join_source():
    yaml_text = """
version: 1.1
source: cat.sch.src_fact_sales
joins:
  - name: dim_site
    source: cat.sch.src_c_dim_site
    "on": source.site = dim_site.site
dimensions:
  - name: fiscper
    expr: source.fiscper
  - name: region
    expr: dim_site.region
measures:
  - name: revenue
    expr: SUM(source.amount)
"""
    join_key_map = {
        "C_Dim_Site": {"alias": "dim_site"},
        "Dim_Site": {"alias": "dim_site"},
    }
    # The run-wide map keeps one table per alias (the last one).
    assert view_aliases({}, {"dim_site": "Dim_Site"}, join_key_map) == {
        "dim_site": "Dim_Site"
    }
    mappings, _gaps = assemble_mappings(
        {"Fact_Sales": yaml_text},
        _RESOLVED,
        {"Fact_Sales": "cat.sch.fact_sales"},
        join_key_map,
        {"dataset_id": "m"},
    )
    assert (
        mappings["Fact_Sales"]["dimensions"]["region"]["pbi_dim_table"] == "C_Dim_Site"
    )


def test_a_supplied_mapping_naming_a_dimension_the_view_no_longer_has_is_refused():
    old = {
        "time_dimension": {"ucmv": {"mode": "column", "name": "fiscper"}},
        "dimensions": {"comp_code": {"ucmv_column": "comp_code"}},
    }
    reason = mapping_fits_view(old, _SALES_YAML)
    assert reason == (
        "the supplied mapping names comp_code, which the deployed view has no "
        "dimension for"
    )
    fits = {
        "time_dimension": {"ucmv": {"mode": "column", "name": "fiscper"}},
        "dimensions": {"company_id": {"ucmv_column": "company_id"}},
    }
    assert mapping_fits_view(fits, _SALES_YAML) == ""


class _Generator:
    def _run(self, **kwargs):
        return json.dumps(
            {
                "yaml": {
                    "Fact_Sales": _SALES_YAML,
                    "Fact_Stock": _SALES_YAML.replace("fact_sales", "fact_stock"),
                    "Fact_Plan": _SALES_YAML.replace("fact_sales", "fact_plan"),
                    "Dim_Calendar": _CALENDAR_YAML,
                },
                "resolved_measures_by_table": _RESOLVED,
                # A mapping written for an earlier version of the stock view.
                "pbi_ucmv_mapping": {
                    "Dim_Calendar": {
                        "time_dimension": {"ucmv": {"name": "fiscper"}},
                        "dimensions": {"comp_code": {"ucmv_column": "comp_code"}},
                    }
                },
            }
        )


class _Deployer:
    def _run(self, **kwargs):
        return json.dumps(
            {
                "deployment_results": {
                    "Fact_Sales": {"status": "deployed"},
                    "Fact_Stock": {"status": "deployed"},
                    "Fact_Plan": {
                        "status": "error",
                        "message": "TABLE_OR_VIEW_NOT_FOUND",
                    },
                    "Dim_Calendar": {"status": "deployed"},
                }
            }
        )


class _Reconciler:
    def __init__(self):
        self.asked = []

    def _run(self, **kwargs):
        mappings = json.loads(kwargs["mappings_json"])
        self.asked.append(sorted(mappings))
        summary = {"cells_total": 4, "cells_aligned": 4, "total_measures": 1}
        views = {
            "Fact_Sales": {
                "status": "compared",
                "measures": {"revenue": {"pct_aligned": 100.0}},
                "summary": {**summary, "overall_cell_pct": 100.0},
            },
            "Fact_Stock": {
                "status": "not_compared",
                "reason": "none of the 1 period(s) on either side is closed",
                "measures": {},
                "summary": {"cells_total": 0, "cells_aligned": 0},
            },
        }
        return json.dumps(
            {
                "views": {k: v for k, v in views.items() if k in mappings},
                "overall": {"cells_total": 4, "overall_cell_pct": 100.0},
            }
        )


def test_every_view_of_the_run_ends_with_a_status():
    reconciler = _Reconciler()
    out = run_iterative_ucmv_generation(
        generator=_Generator(),
        deployer=_Deployer(),
        reconciler=reconciler,
        gen_kwargs={"config_json": json.dumps({"join_key_map": _JOIN_KEY_MAP})},
        deploy_kwargs={"catalog": "cat", "schema_name": "sch", "warehouse_id": "wh"},
        max_cycles=1,
    )
    assert reconciler.asked == [["Fact_Sales", "Fact_Stock"]]
    status = out["reconciliation_status"]
    # The invariant: views in = views reported. A view the warehouse refused is out of
    # the answer's yaml (under deploy_refused) and still reported, as not deployed.
    assert set(out["deploy_refused"]) == {"Fact_Plan"}
    assert set(status["views"]) == set(out["yaml"]) | set(out["deploy_refused"])
    views = status["views"]
    assert views["Fact_Sales"] == {
        "status": "compared",
        "measures": 1,
        "cells": 4,
        "measures_pbi_error": 0,
        "measures_pbi_text": 0,
    }
    assert views["Fact_Stock"] == {
        "status": "not_compared",
        "reason": "none of the 1 period(s) on either side is closed",
    }
    assert views["Fact_Plan"]["status"] == "not_deployed"
    assert "TABLE_OR_VIEW_NOT_FOUND" in views["Fact_Plan"]["reason"]
    # No period dimension; the supplied mapping does not fit the deployed YAML either.
    assert views["Dim_Calendar"]["status"] == "not_compared"
    assert views["Dim_Calendar"]["reason"].startswith("no period dimension")
    assert status["counts"] == {"compared": 1, "not_compared": 2, "not_deployed": 1}
    # The final reconciliation keeps the view no cycle scored, with its reason.
    assert out["reconciliation"]["views"]["Fact_Stock"]["status"] == "not_compared"
    assert out["cycles"][0]["not_compared"] == {
        "Fact_Stock": "none of the 1 period(s) on either side is closed"
    }
    assert any(
        w.startswith("reconciliation: 3 of 4 view(s) not compared with Power BI")
        for w in out["warnings"]
    )


def test_the_loop_result_keeps_views_no_cycle_scored():
    def reconcile(yaml_specs, mappings):
        return {
            "views": {
                "a": {
                    "status": "compared",
                    "summary": {
                        "cells_total": 2,
                        "cells_aligned": 2,
                        "overall_cell_pct": 100.0,
                    },
                },
                "b": {"status": "not_compared", "reason": "why", "summary": {}},
                "c": {"error": "boom", "status": "not_compared", "reason": "boom"},
            },
            "overall": {"cells_total": 2, "overall_cell_pct": 100.0},
        }

    result = run_reconciliation_loop(
        generate=lambda fb: {"yaml": {"a": "y", "b": "y", "c": "y"}, "mappings": {}},
        deploy=lambda y: {"ok": True},
        reconcile=reconcile,
        max_cycles=1,
    )
    assert set(result.final_reconciliation["views"]) == {"a", "b", "c"}
    assert result.final_reconciliation["overall"]["views_by_status"] == {
        "compared": 1,
        "not_compared": 2,
    }


def test_run_statuses_name_a_view_nobody_mapped():
    out = run_statuses({"yaml": {"v": "y"}, "cycles": [{}], "reconciliation": {}})
    assert out["views"]["v"]["status"] == "not_compared"
    assert "no reconciliation mapping" in out["views"]["v"]["reason"]
