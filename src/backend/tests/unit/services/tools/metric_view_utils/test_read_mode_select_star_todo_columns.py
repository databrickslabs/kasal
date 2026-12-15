"""Read mode without the loop: a ``SELECT *`` source view and its TODO calculated columns.

A source view that is ``SELECT *`` of a table shows no column list, so its columns cannot be read
off the DDL and nothing was checked against it (``unchecked_sources``). The generator still
knows which of its columns are DAX calculated columns the view leaves as a ``-- TODO calc
column``: those do not exist. The live e2e run deployed six views that read one
(``dim_wkctr.cwc_filter`` in five, ``source.date_key`` in FT_HR_B's join) and all six failed with
FIELD_NOT_FOUND / UNRESOLVED_COLUMN. Such a column is now treated as absent for a ``SELECT *``
view too: what reads it is dropped with the reason, and the offline check names it.
"""

from types import SimpleNamespace

import yaml

from src.services.tools.metric_view_utils.mquery_parser import MQueryParser
from src.services.tools.metric_view_utils.pipeline import MetricViewPipeline
from src.services.tools.metric_view_utils.source_column_guard import guard_view
from src.services.tools.metric_view_utils.source_layer_check import (
    check_source_layer_references,
)
from src.services.tools.uc_metric_view_generator_utils.pipeline_run import (
    declared_layer_columns,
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
        "table_name": "Fact_Ops",
        "transpiled_sql": _native(
            "SELECT plant_key, fiscper, SUM(hours) AS hours FROM cat.sch.ops "
            "GROUP BY plant_key, fiscper"
        ),
        "validation_passed": "Yes",
    },
    {
        "table_name": "Dim_Plant",  # SELECT * of a table: no column list
        "transpiled_sql": _native("select distinct * from cat.sch.plant"),
        "validation_passed": "Yes",
    },
]
MEASURES = [
    {
        "measure_name": "Hours",
        "dax_expression": "SUM(Fact_Ops[hours])",
        "original_name": "Hours",
        "proposed_allocation": "Fact_Ops",
    },
    {
        "measure_name": "Filtered Hours",
        "dax_expression": "CALCULATE(SUM(Fact_Ops[hours]), Dim_Plant[CWC_Filter] = 1)",
        "original_name": "Filtered Hours",
        "proposed_allocation": "Fact_Ops",
    },
]


def _config() -> dict:
    return {
        "read_from_source_layer": True,
        "table_mquery_expressions": {
            m["table_name"]: m["transpiled_sql"] for m in MQUERY
        },
        "join_key_map": {
            "Dim_Plant": {
                "alias": "dim_plant",
                "join_key": "plant_key",
                "dim_columns": ["plant_key", "plant_name", "cwc_filter"],
            }
        },
        # A calculated column the source view cannot define: it stays a TODO in the DDL.
        "calculated_columns": {
            "Dim_Plant": [
                {
                    "name": "CWC_Filter",
                    "expression": 'IF(Dim_Plant[type] = "A", 1, 0)',
                    "data_type": "",
                }
            ]
        },
    }


def _parsed():
    return SimpleNamespace(
        mquery_tables=MQueryParser().parse_json(MQUERY), scan_data={}
    )


def _emit(source_columns: dict) -> tuple[MetricViewPipeline, dict]:
    pipeline = MetricViewPipeline(
        mapping=[dict(m) for m in MEASURES],
        mquery_tables=_parsed().mquery_tables,
        config=_config(),
        source_columns=source_columns,
    )
    pipeline.run()
    return pipeline, pipeline.emit_all_yaml(catalog="tgt", schema="ucmv")


def _reads_cwc_filter(yaml_text: str) -> bool:
    spec = yaml.safe_load(yaml_text)
    texts = [str(d.get("expr")) for d in spec.get("dimensions", [])]
    texts += [str(m.get("expr")) for m in spec.get("measures", [])]
    texts += [str(j.get("on")) for j in spec.get("joins", [])]
    return any("cwc_filter" in t.lower() for t in texts)


def test_the_select_star_view_has_no_column_list_but_a_todo_calc_column():
    declared = declared_layer_columns(_parsed(), _config())
    assert declared["Dim_Plant"] == []  # unknown: SELECT *


def test_the_offline_check_names_a_todo_column_of_a_select_star_view():
    """The YAML as it was: it reads the TODO column, and the check now says so."""
    pipeline, out = _emit({})
    assert _reads_cwc_filter(out["Fact_Ops"])
    report = check_source_layer_references(out, pipeline.source_layer_views)
    problems = report["problems"].get("Fact_Ops", [])
    assert any("dim_plant.cwc_filter" in p for p in problems), report


def test_what_reads_a_todo_column_of_a_select_star_view_is_dropped_with_the_reason():
    pipeline, out = _emit(declared_layer_columns(_parsed(), _config()))
    assert not _reads_cwc_filter(out["Fact_Ops"])
    spec = yaml.safe_load(out["Fact_Ops"])
    # Everything else of the SELECT * view is still read: its columns are not known to lack it.
    assert "dim_plant.plant_name" in [d["expr"] for d in spec["dimensions"]]
    assert [m["name"] for m in spec["measures"]] == ["hours"]
    report = check_source_layer_references(out, pipeline.source_layer_views)
    assert report["problems"] == {}

    gaps = pipeline.get_results()["limitations"]["source_column_gaps"]
    by_name = {(g["kind"], g["name"]): g["reason"] for g in gaps}
    assert "cwc_filter" in by_name[("dimension", "cwc_filter")]
    assert "TODO" in by_name[("dimension", "cwc_filter")]
    assert "cwc_filter" in by_name[("measure", "filtered_hours")]


def test_a_join_keyed_on_a_todo_column_of_a_select_star_fact_is_dropped():
    """FT_HR_B: ``SELECT *`` of a table, joined to the calendar on its TODO ``date_key``."""
    result = guard_view(
        "FT_HR_B",
        joins=[
            {
                "name": "dim_calendar",
                "source": "tgt.ucmv.src_c_dim_calendar",
                "on": "source.date_key = dim_calendar.date_id",
            }
        ],
        dimensions=[
            {"name": "year", "expr": "dim_calendar.year"},
            {"name": "kbi", "expr": "source.kbi"},
        ],
        measures=[],
        fact_columns=None,  # SELECT *: not known
        columns_by_key={"C_Dim_calendar": frozenset({"date_id", "year"})},
        key_by_view={"tgt.ucmv.src_c_dim_calendar": "C_Dim_calendar"},
        absent_by_key={"FT_HR_B": frozenset({"date_key"})},
    )
    assert result.joins == []
    assert [d["name"] for d in result.dimensions] == ["kbi"]
    join_gap = next(g for g in result.gaps if g.kind == "join")
    assert "date_key" in join_gap.reason and "TODO" in join_gap.reason


def test_without_todo_columns_an_unknown_view_is_not_checked():
    result = guard_view(
        "F",
        joins=[],
        dimensions=[{"name": "x", "expr": "source.anything"}],
        measures=[],
        fact_columns=None,
        columns_by_key={},
        key_by_view={},
    )
    assert [d["name"] for d in result.dimensions] == ["x"] and result.gaps == []
