"""The generator's source_layer_ddl is accepted as it is by emit / deploy."""

import json

import pytest

from src.services.tools.ucmv_source_layer_tool import UCMVSourceLayerTool
from src.services.tools.ucmv_source_layer_utils.ddl_input import (
    entries_from_source_layer_ddl,
)
from src.services.tools.ucmv_source_layer_utils.sql_types import SqlResult
from src.services.tools.ucmv_source_layer_utils.view_specs import emit_source_layer

_HEADER = "CREATE OR REPLACE MATERIALIZED VIEW `gen`.`old`.`{leaf}`\n  COMMENT 'x'\n"
DDL = {
    "Dim Plant": {
        "ddl": _HEADER.format(leaf="src_dim_plant")
        + "AS\nSELECT plant FROM raw.md.plant",
        "error": None,
        "todo_steps": [],
    },
    "Selector_Act_UC_%age": {
        "ddl": _HEADER.format(leaf="src_selector_act_uc_pctage")
        + "AS\nSELECT *\n       -- TODO calc column 'x': a; b\nFROM raw.md.sel",
        "error": None,
        "todo_steps": ["CalcColumn 'x': a; b"],
    },
    "Broken": {"ddl": "", "error": "emit failed", "todo_steps": []},
}


def _no_filter(_table):
    return False


def _emit(ddl, **kwargs):
    return emit_source_layer(
        entries_json=kwargs.pop("entries_json", None),
        catalog="cat",
        schema="new",
        row_filters_json=kwargs.pop("row_filters_json", None),
        materialized=True,
        scope_json=None,
        source_layer_ddl=ddl,
    )


def test_not_given_is_none():
    assert entries_from_source_layer_ddl(None, "c", "s", _no_filter) is None


def test_each_view_keeps_its_name_in_the_tools_schema():
    views = _emit(json.dumps(DDL))["views"]
    assert views["Dim Plant"]["target"] == "`cat`.`new`.`src_dim_plant`"
    assert (
        views["Selector_Act_UC_%age"]["target"]
        == "`cat`.`new`.`src_selector_act_uc_pctage`"
    )
    assert "FROM raw.md.plant" in views["Dim Plant"]["ddl"]
    assert "`old`" not in views["Dim Plant"]["ddl"]


def test_todo_steps_are_carried_and_errors_reported():
    views = _emit(DDL)["views"]
    assert views["Selector_Act_UC_%age"]["todo_steps"] == ["CalcColumn 'x': a; b"]
    assert "emit failed" in views["Broken"]["error"]
    assert views["Broken"]["ddl"] == ""


def test_the_generators_whole_result_object_is_accepted():
    views = _emit({"source_layer_ddl": DDL, "yaml": "..."})["views"]
    assert set(views) == set(DDL)


def test_a_body_with_a_second_statement_is_refused():
    bad = {
        "T": {
            "ddl": _HEADER.format(leaf="src_t") + "AS\nSELECT 1; DROP TABLE raw.md.x",
            "error": None,
        }
    }
    with pytest.raises(ValueError, match="read-only SELECT"):
        _emit(bad)


def test_a_row_filter_in_the_ddl_needs_row_filters():
    filtered = {
        "T": {
            "ddl": _HEADER.format(leaf="src_t")
            + "  WITH ROW FILTER `g`.`s`.`fn` ON (company)\nAS\nSELECT * FROM raw.md.t",
            "error": None,
        }
    }
    views = _emit(filtered)["views"]
    assert "row filter" in views["T"]["error"]
    views = _emit(
        filtered,
        row_filters_json='{"T": {"function": "g.s.fn", "columns": ["company"]}}',
    )["views"]
    assert not views["T"]["error"]
    assert "ROW FILTER" in views["T"]["ddl"]


def test_not_both_inputs():
    with pytest.raises(ValueError, match="not both"):
        _emit(DDL, entries_json='[{"table": "A", "source_table": "raw.s.a"}]')


def test_a_list_is_refused_with_the_expected_shape():
    with pytest.raises(ValueError, match="source_layer_ddl must be a JSON object"):
        _emit("[1, 2]")


def test_deploy_takes_source_layer_ddl_directly():
    executed = []

    def fake_sql(statement):
        executed.append(statement)
        return SqlResult()

    tool = UCMVSourceLayerTool(catalog="cat", schema_name="new")
    tool._sql = lambda _get: fake_sql
    out = json.loads(tool._run(action="deploy", source_layer_ddl=json.dumps(DDL)))
    statuses = {s["view"]: s["status"] for s in out["deploy"]}
    assert statuses["`cat`.`new`.`src_dim_plant`"] == "deployed"
    assert statuses["`cat`.`new`.`src_selector_act_uc_pctage`"] == "deployed"
    assert statuses["Broken"] == "not deployed"
