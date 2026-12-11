"""Conformed dimensions on a combined source: the key each arm exposes under one union name,
the join declared once, a dimension filter that resolves, and the refusal when one fact
does not join the dimension."""

import re

from src.services.tools.metric_view_utils.data_classes import TableInfo
from src.services.tools.metric_view_utils.pipeline import MetricViewPipeline

KEY = "combined_factsales_facttarget"
JOIN_LINE = "  - name: dim_calendar\n"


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


def _dim_calendar():
    return TableInfo(
        table_name="dim_calendar",
        source_table="cat.sch.dim_calendar",
        aggregate_columns=[{"name": "Year", "source_col": "Year"}],
        group_by_columns=["CalKey"],
        calculated_columns=[],
        is_fact=False,
        full_sql="",
    )


def _mquery(target_aggs=("Budget",)):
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
            list(target_aggs),
        ),
        "dim_calendar": _dim_calendar(),
    }


SOURCE_COLUMNS = {
    "FactSales": ["CalDate", "CalMonth", "Region", "Channel", "Amount"],
    "FactTarget": ["CalMonth", "Region", "Product", "Budget", "Amount"],
    "dim_calendar": ["CalKey", "CalMonth", "Year"],
}


def _join(key_col, dim_col="CalKey"):
    return {
        "name": "dim_calendar",
        "source": "cat.sch.dim_calendar",
        "join_on": f"source.{key_col} = dim_calendar.{dim_col}",
        "dim_columns": [],
    }


def _pipeline(mapping, enrichment, mquery=None, source_columns=None):
    cfg = {
        "read_from_source_layer": True,
        "reconciliation_active": True,
        "cross_table_union_sources": True,
        "source_layer_materialized": False,
        "enrichment_joins": enrichment,
    }
    return MetricViewPipeline(
        mapping=mapping,
        mquery_tables=mquery or _mquery(),
        config=cfg,
        source_columns=source_columns or SOURCE_COLUMNS,
    )


def _measure(name, dax, alloc="FactSales"):
    return {
        "measure_name": name,
        "original_name": name,
        "dax_expression": dax,
        "proposed_allocation": alloc,
    }


def _reasons(p):
    return [d["reason"] for d in p._limitations.get("cross_table_deferred", [])]


def _emitted(yaml_text, name):
    """True when the view writes the measure as a measure (not as a comment line)."""
    return re.search(rf"^  - name: {re.escape(name)}$", yaml_text, re.M) is not None


FILTERED_RATIO = _measure(
    "Attainment Filtered",
    "DIVIDE(CALCULATE(SUM(FactSales[Amount]), dim_calendar[Year] = 2024), SUM(FactTarget[Budget]))",
)


def test_conformed_dimension_is_declared_once_and_its_filter_resolves():
    enrichment = {"FactSales": [_join("CalMonth")], "FactTarget": [_join("CalMonth")]}
    p = _pipeline([FILTERED_RATIO], enrichment)
    p.run()
    assert KEY in p.combined_sources
    yaml_text = p.emit_all_yaml("cat", "sch")[KEY]
    assert yaml_text.count(JOIN_LINE) == 1
    assert "source.dim_calendar_calkey = dim_calendar.CalKey" in yaml_text
    ddl = p.source_layer_views[KEY]["ddl"]
    assert "CalMonth AS dim_calendar_calkey" in ddl


def test_each_fact_names_the_dimension_key_differently_and_each_arm_exposes_its_own():
    enrichment = {"FactSales": [_join("CalDate")], "FactTarget": [_join("CalMonth")]}
    p = _pipeline([FILTERED_RATIO], enrichment)
    p.run()
    assert KEY in p.combined_sources
    yaml_text = p.emit_all_yaml("cat", "sch")[KEY]
    ddl = p.source_layer_views[KEY]["ddl"]
    # the sales arm reads its own key column, the target arm its own, under one union name
    assert "CalDate AS dim_calendar_calkey" in ddl
    assert "CalMonth AS dim_calendar_calkey" in ddl
    assert "dim_calendar_calkey" in yaml_text


def test_conformed_key_is_a_join_column_not_a_summed_measure():
    enrichment = {"FactSales": [_join("CalMonth")], "FactTarget": [_join("CalMonth")]}
    p = _pipeline([FILTERED_RATIO], enrichment)
    p.run()
    yaml_text = p.emit_all_yaml("cat", "sch")[KEY]
    assert not _emitted(yaml_text, "dim_calendar_calkey")
    assert "SUM(COALESCE(source.dim_calendar_calkey" not in yaml_text


def test_dimension_filter_inside_calculate_reads_the_conformed_dimension():
    # A CALCULATE whose filter is a literal predicate on a conformed dimension filters the
    # dimension's column through its join (measure_column_binding), never a fact column of
    # that name: the combined source has no Year.
    enrichment = {"FactSales": [_join("CalMonth")], "FactTarget": [_join("CalMonth")]}
    p = _pipeline([FILTERED_RATIO], enrichment)
    p.run()
    assert KEY in p.combined_sources
    yaml_text = p.emit_all_yaml("cat", "sch")[KEY]
    assert _emitted(yaml_text, "attainment_filtered")
    assert "dim_calendar.Year = 2024" in yaml_text
    assert "source.Year" not in yaml_text


def test_dimension_only_one_fact_joins_refuses_the_measure_that_reads_it():
    enrichment = {"FactSales": [_join("CalMonth")]}
    p = _pipeline([FILTERED_RATIO], enrichment)
    p.run()
    assert p.combined_sources == {}
    assert any("do not both join" in r for r in _reasons(p))


def test_composed_measure_is_built_from_its_component_measures_on_the_union():
    # the components are emitted as measures of the view, and the composed one reads them
    mapping = [
        _measure("Target Base", "SUM(FactTarget[Budget])", "FactTarget"),
        _measure("Sales Base", "SUM(FactSales[Amount])"),
        _measure("Attainment Composed", "DIVIDE([Sales Base], [Target Base])"),
    ]
    enrichment = {"FactSales": [_join("CalMonth")], "FactTarget": [_join("CalMonth")]}
    p = _pipeline(mapping, enrichment)
    p.run()
    assert KEY in p.combined_sources
    yaml_text = p.emit_all_yaml("cat", "sch")[KEY]
    assert _emitted(yaml_text, "attainment_composed")
    assert _emitted(yaml_text, "sales_base") and _emitted(yaml_text, "target_base")
    # no member reads the dimension, so the conformed join is not declared
    assert yaml_text.count(JOIN_LINE) == 0


def test_a_column_both_facts_have_is_read_under_the_renamed_name_by_the_composed_measure():
    mapping = [
        _measure("Sales Amount", "SUM(FactSales[Amount])"),
        _measure("Target Budget", "SUM(FactTarget[Budget])", "FactTarget"),
        _measure("Composed Amount Ratio", "DIVIDE([Sales Amount], [Target Budget])"),
    ]
    p = _pipeline(
        mapping,
        {},
        mquery=_mquery(target_aggs=("Budget", "Amount")),
    )
    p.run()
    assert KEY in p.combined_sources
    yaml_text = p.emit_all_yaml("cat", "sch")[KEY]
    assert _emitted(yaml_text, "composed_amount_ratio")
    assert "source.Amount__factsales" in yaml_text
