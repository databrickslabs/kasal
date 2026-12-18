"""Read mode without the reconciliation loop: the metric views name the source views' columns.

The generator writes the source-layer DDL and the metric-view YAML. Without the loop no view is
deployed, so no column is read from the warehouse; the YAML used to name columns after the Power
BI model (``month_name`` for the view's ``MonthName``, a calculated column the view leaves as a
TODO), and 27 of 28 metric views failed on deploy (UNRESOLVED_COLUMN / FIELD_NOT_FOUND). The
columns are now read off the DDL (``source_view_columns``) and used as the loop uses the ones it
reads, and an offline check (``source_layer_check``) names any reference left that would fail.
"""

from types import SimpleNamespace

import yaml

from src.services.tools.metric_view_utils.mquery_parser import MQueryParser
from src.services.tools.metric_view_utils.pipeline import MetricViewPipeline
from src.services.tools.metric_view_utils.source_layer_check import (
    check_source_layer_references,
)
from src.services.tools.uc_metric_view_generator_utils.pipeline_run import (
    declared_layer_columns,
    source_column_inputs,
)


def _native(sql: str) -> str:
    return (
        'let\n    Source = Value.NativeQuery(Databricks.Catalogs("example.com", '
        '"/sql/1.0/warehouses/x", []){[Name="cat",Kind="Database"]}[Data], "'
        + sql
        + '", null, [EnableFolding=true])\nin\n    Source'
    )


MQUERY = [
    {
        "table_name": "Fact_Sales",
        "transpiled_sql": _native(
            "SELECT fiscper, comp_code, SUM(amount) AS amount FROM cat.sch.sales "
            "GROUP BY fiscper, comp_code"
        ),
        "validation_passed": "Yes",
    },
    {
        "table_name": "C_Dim_calendar",
        "transpiled_sql": _native(
            "select distinct fiscper, fiscper3 as Month, fiscyear as Year, MonthName "
            "from cat.sch.cal"
        ),
        "validation_passed": "Yes",
    },
]
MEASURES = [
    {
        "measure_name": "Total Amount",
        "dax_expression": "SUM(Fact_Sales[amount])",
        "original_name": "Total Amount",
        "proposed_allocation": "Fact_Sales",
    },
]


def _config(**extra) -> dict:
    return {
        "read_from_source_layer": True,
        "table_mquery_expressions": {
            m["table_name"]: m["transpiled_sql"] for m in MQUERY
        },
        "join_key_map": {
            "C_Dim_calendar": {
                "alias": "dim_calendar",
                "join_key": "fiscper",
                "dim_columns": ["fiscper", "month", "month_name", "past_flag"],
            }
        },
        # A calculated column the source view cannot define: it stays a TODO in the DDL.
        "calculated_columns": {
            "C_Dim_calendar": [
                {
                    "name": "Past_flag",
                    "expression": "CALCULATE(MAX(C_Dim_calendar[fiscper]))",
                    "data_type": "",
                }
            ]
        },
        **extra,
    }


def _parsed():
    return SimpleNamespace(
        mquery_tables=MQueryParser().parse_json(MQUERY), scan_data={}
    )


def _emit(config: dict, source_columns: dict) -> tuple[MetricViewPipeline, dict]:
    parsed = _parsed()
    pipeline = MetricViewPipeline(
        mapping=[dict(m) for m in MEASURES],
        mquery_tables=parsed.mquery_tables,
        config=config,
        source_columns=source_columns,
    )
    pipeline.run()
    return pipeline, pipeline.emit_all_yaml(catalog="tgt", schema="ucmv")


def _dimension_exprs(yaml_text: str) -> list[str]:
    return [d["expr"] for d in yaml.safe_load(yaml_text).get("dimensions", [])]


def test_the_columns_of_each_view_are_read_off_its_ddl():
    declared = declared_layer_columns(_parsed(), _config())
    assert declared == {
        "Fact_Sales": ["fiscper", "comp_code", "amount"],
        "C_Dim_calendar": ["fiscper", "Month", "Year", "MonthName"],
    }


def test_no_columns_are_declared_outside_read_mode_or_with_use_source_columns_off():
    assert (
        declared_layer_columns(_parsed(), _config(read_from_source_layer=False)) == {}
    )
    assert declared_layer_columns(_parsed(), _config(use_source_columns=False)) == {}


def test_without_declared_columns_the_yaml_names_columns_the_view_does_not_have():
    """The bug as it was: the model's names, and the TODO calculated column."""
    pipeline, out = _emit(_config(), {})
    exprs = _dimension_exprs(out["Fact_Sales"])
    assert "dim_calendar.month_name" in exprs
    assert "dim_calendar.past_flag" in exprs
    report = check_source_layer_references(out, pipeline.source_layer_views)
    assert "Fact_Sales" in report["problems"]
    assert any("past_flag" in p for p in report["problems"]["Fact_Sales"])


def test_with_declared_columns_every_reference_is_a_column_of_its_view():
    config = _config()
    pipeline, out = _emit(config, declared_layer_columns(_parsed(), config))
    exprs = _dimension_exprs(out["Fact_Sales"])
    # The view's own spelling, and no dimension on the untranslated calculated column.
    assert "dim_calendar.MonthName" in exprs
    assert not any("past_flag" in e.lower() for e in exprs)
    report = check_source_layer_references(out, pipeline.source_layer_views)
    assert report["problems"] == {}
    assert report["views_checked"] == len(out)
    # The configured column the view lacks is reported, not silently dropped.
    limitations = pipeline.get_results()["limitations"]
    left_out = limitations.get("dimension_columns_not_in_source_view")
    assert left_out == {"C_Dim_calendar": ["past_flag"]}


def test_the_loop_s_own_generations_never_declare_columns():
    assert source_column_inputs(None, {"_in_recon_loop": True}) == {
        "source_columns_json": None,
        "declare_source_columns": False,
    }
    assert source_column_inputs("{}", {})["declare_source_columns"] is True
