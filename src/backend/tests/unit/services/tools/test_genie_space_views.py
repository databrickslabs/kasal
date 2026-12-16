"""The metric views a Genie space is built on (live round 3: the pipeline flow's Genie step
listed the catch-all, views without a measure, and views nothing had deployed)."""

import json
from unittest.mock import MagicMock

from src.services.tools.genie_space_generator_tool import GenieSpaceGeneratorTool
from src.services.tools.genie_space_views import (
    CATCH_ALL_VIEW,
    api_error_hint,
    genie_metric_views,
)
from tests.unit.services.tools.test_genie_space_generator_tool import (
    _make_requests_mock,
    _run_tool,
)

WITH_MEASURE = "version: 1.1\nsource: c.s.t\nmeasures:\n  - name: m\n    expr: SUM(v)\n"
NO_MEASURE = "version: 1.1\nsource: c.s.t\ndimensions:\n  - name: d\n    expr: d\n"
GENERATOR = {
    "yaml": {
        "FT_BPC003": WITH_MEASURE,
        "C_Dim_Calendar_daily": WITH_MEASURE,  # the summary says 0 measures
        "Dim_Region": NO_MEASURE,
        CATCH_ALL_VIEW: WITH_MEASURE,
    },
    "specs_summary": {
        "FT_BPC003": {"view_name": "mv_bpc003", "measures": 65},
        "C_Dim_Calendar_daily": {"view_name": "mv_c_dim_calendar_daily", "measures": 0},
    },
}


def test_generator_answer_gives_the_deployer_names_of_the_views_with_measures():
    views = genie_metric_views(GENERATOR, "cat", "my-schema")
    # the deployer names a view after the table key, in lower case (not specs_summary's
    # view_name): that is the view a deploy of this answer creates
    assert views.names == ["cat.my-schema.ft_bpc003"]
    assert not views.refusal


def test_generator_answer_without_a_summary_reads_the_yaml():
    views = genie_metric_views({"yaml": {"A": WITH_MEASURE, "B": NO_MEASURE}}, "c", "s")
    assert views.names == ["c.s.a"]


def test_deployer_answer_gives_the_views_it_created():
    deploy = {
        "deployment_results": {
            "FT_BPC003": {"status": "deployed", "view_name": "cat.sch.ft_bpc003"},
            "FT_QSE": {"status": "deployed_incomplete", "view_name": "cat.sch.ft_qse"},
            "fact_pe002": {"status": "error", "view_name": "cat.sch.fact_pe002"},
            "Dim_Region": {"status": "skipped", "message": "empty"},
        },
        "yaml": GENERATOR["yaml"],
    }
    views = genie_metric_views(deploy, "cat", "sch")
    assert views.names == ["cat.sch.ft_bpc003", "cat.sch.ft_qse"]


def test_dry_run_deploy_is_refused_with_the_fix():
    deploy = {
        "deployment_results": {
            "FT_BPC003": {"status": "validated", "view_name": "cat.sch.ft_bpc003"}
        }
    }
    views = genie_metric_views(deploy, "cat", "sch")
    assert views.names == []
    assert "dry run" in views.refusal and "dry_run false" in views.refusal


def test_hint_only_for_a_missing_table():
    detail = '{"message":"Table \'c.s.ft_bpc003\' does not exist"}'
    assert "deploy them first" in api_error_hint(detail, "c", "s")
    assert api_error_hint('{"message":"quota"}', "c", "s") == ""


def test_tool_refuses_a_dry_run_without_calling_the_api():
    tool = GenieSpaceGeneratorTool()
    mock_requests = _make_requests_mock()
    deploy = {
        "deployment_results": {
            "T": {"status": "validated", "view_name": "cat.sch.t"},
        }
    }
    answer = json.loads(
        _run_tool(
            tool,
            mock_requests,
            ucmv_output=json.dumps(deploy),
            warehouse_id="wh",
            catalog="cat",
            schema_name="sch",
        )
    )
    assert set(answer) == {"error"} and "dry run" in answer["error"]
    mock_requests.post.assert_not_called()


def test_tool_names_the_fix_when_the_api_reports_a_missing_table():
    tool = GenieSpaceGeneratorTool()
    mock_requests = _make_requests_mock()
    refused = MagicMock(
        status_code=403, text="Table 'cat.sch.ft_bpc003' does not exist"
    )
    mock_requests.post.return_value = refused
    answer = json.loads(
        _run_tool(
            tool,
            mock_requests,
            ucmv_output=json.dumps(GENERATOR),
            warehouse_id="wh",
            catalog="cat",
            schema_name="sch",
        )
    )
    assert answer["error"] == "Genie API returned HTTP 403"
    assert "deploy them first" in answer["hint"]
    tables = json.loads(answer["payload_sent"]["serialized_space"])
    assert "ft_bpc003" in json.dumps(tables)
    assert "none_allocated_measures" not in json.dumps(tables)
    assert "dim_region" not in json.dumps(tables)
