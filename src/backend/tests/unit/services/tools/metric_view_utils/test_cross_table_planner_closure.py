"""Cross-fact planning through referenced measures (helper closure), column and selector refusals."""

import pytest

from src.services.tools.metric_view_utils.cross_table_source_planner import (
    _unsafe_reason,
)
from src.services.tools.metric_view_utils.data_classes import TableInfo
from src.services.tools.metric_view_utils.pipeline import MetricViewPipeline

KEY = "combined_factsales_facttarget"


def _fact(name, source_table, grain, aggs):
    return TableInfo(
        table_name=name,
        source_table=source_table,
        aggregate_columns=[{"name": n, "source_col": n} for n in aggs],
        group_by_columns=list(grain),
        calculated_columns=[],
        is_fact=True,
        full_sql="",
    )


def _facts():
    return {
        "FactSales": _fact(
            "FactSales",
            "cat.sch.fact_sales",
            ["CalMonth", "Region", "Channel"],
            ["Amount"],
        ),
        "FactTarget": _fact(
            "FactTarget",
            "cat.sch.fact_target",
            ["CalMonth", "Region", "Product"],
            ["Budget"],
        ),
    }


def _pipeline(mapping, mquery):
    cfg = {
        "read_from_source_layer": True,
        "reconciliation_active": True,
        "cross_table_union_sources": True,
        "source_layer_materialized": False,
    }
    return MetricViewPipeline(mapping=mapping, mquery_tables=mquery, config=cfg)


def _reasons(p):
    return [d["reason"] for d in p._limitations.get("cross_table_deferred", [])]


def _measure(name, dax, alloc="FactSales"):
    return {
        "measure_name": name,
        "original_name": name,
        "dax_expression": dax,
        "proposed_allocation": alloc,
    }


def _helper_mapping():
    return [
        _measure("Sales Base", "SUM(FactSales[Amount])"),
        _measure("Target Base", "SUM(FactTarget[Budget])", "FactTarget"),
        _measure(
            "Attainment Via Helpers", "DIVIDE(CALCULATE([Sales Base]), [Target Base])"
        ),
    ]


def test_two_fact_measure_through_helper_measures_joins_the_view_with_its_members():
    p = _pipeline(_helper_mapping(), _facts())
    p.run()
    assert KEY in p.combined_sources
    yaml_text = p.emit_all_yaml("cat", "sch")[KEY]
    assert "name: attainment_via_helpers" in yaml_text
    # the members the ratio reads are on the view too, so the reference resolves there
    assert "name: sales_base" in yaml_text and "name: target_base" in yaml_text


def test_calculate_wrapper_without_filters_is_not_a_context_change():
    assert (
        _unsafe_reason("DIVIDE(CALCULATE([Sales Base]), SUM(FactTarget[Budget]))")
        is None
    )
    assert (
        _unsafe_reason(
            'DIVIDE(CALCULATE([Sales Base], FactSales[Region] = "X"), SUM(FactTarget[Budget]))'
        )
        is not None
    )


@pytest.mark.parametrize(
    "dax",
    [
        'SWITCH(SELECTEDVALUE(Sel[Name]), "A", [Sales Base], [Target Base])',
        "IF(ISFILTERED(FactSales[Region]), [Sales Base], [Target Base])",
    ],
)
def test_selector_logic_over_two_facts_is_not_accepted(dax):
    assert _unsafe_reason(dax) is not None


def test_column_on_the_wrong_fact_is_deferred_with_the_fact_named():
    mapping = [
        _measure("Misplaced", "SUM(FactSales[Budget]) / SUM(FactTarget[Budget])")
    ]
    p = _pipeline(mapping, _facts())
    p.run()
    assert p.combined_sources == {}
    assert any("FactSales[budget]" in r for r in _reasons(p))


def test_reference_to_an_undefined_measure_is_deferred():
    mapping = [
        _measure(
            "Dangling",
            "DIVIDE([Missing Measure], SUM(FactTarget[Budget])) + SUM(FactSales[Amount])",
        )
    ]
    p = _pipeline(mapping, _facts())
    p.run()
    assert p.combined_sources == {}
    assert _reasons(p) and "does not define" in _reasons(p)[0]
