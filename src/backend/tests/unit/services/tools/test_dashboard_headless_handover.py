"""The headless migration's dashboard hand-over, through the real tools.

`kasal run config generate deploy` with `dashboard: true` hands the views the
deploy created to the PBI Visual-UCMV Mapper (tool 94) as `ucmv_output`, and
the creator's (tool 95) answer becomes the run's `dashboard.json` and
`coverage.md`. The SDK writes those files (`kasal.sdk.dashboard_files`); these
tests feed them to, and take them from, the tools themselves, so a change of
either shape breaks here and not in a customer's run.
"""

import json
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

from src.services.tools.databricks_dashboard_creator_tool import \
    DatabricksDashboardCreatorTool
from src.services.tools.pbi_visual_ucmv_mapper_tool import \
    PBIVisualUCMVMapperTool

_PACKAGING = Path(__file__).resolve().parents[6] / "packaging"
if str(_PACKAGING) not in sys.path:
    sys.path.insert(0, str(_PACKAGING))

from kasal.sdk.artifacts import write_run_outputs  # noqa: E402
from kasal.sdk.dashboard_files import (dashboard_info,  # noqa: E402
                                       dashboard_texts)

YAML = (
    "version: 1.1\nsource: dev.sales.fact_sales\n"
    "dimensions:\n  - name: region\n    expr: region\n"
    "measures:\n  - name: total_revenue\n    expr: SUM(revenue)\n"
)
DEPLOY_ANSWER = {
    "deployment_results": {
        "fact_sales": {"status": "deployed", "view_name": "dev.sales.fact_sales_mv"},
        "fact_returns": {"status": "skipped", "message": "empty definition"},
    },
    "summary": {"deployed": 1, "skipped": 1},
    "yaml": {"fact_sales": YAML, "fact_returns": ""},
}


def test_the_mapper_reads_the_views_the_deploy_created() -> None:
    text = dashboard_texts(json.dumps(DEPLOY_ANSWER), [])["deployed_views.json"]
    tool = PBIVisualUCMVMapperTool()

    summaries = tool._build_ucmv_summaries(
        tool._parse_ucmv_output(text), "main", "default"
    )

    # The deployed name, not one built from the catalog and schema given.
    assert [s["view_name"] for s in summaries] == ["dev.sales.fact_sales_mv"]
    assert summaries[0]["measures"] == ["total_revenue"]
    assert summaries[0]["dimensions"] == ["region"]


def _mock_auth() -> MagicMock:
    auth = MagicMock()
    auth.workspace_url = "https://example.cloud.databricks.com"
    auth.get_headers.return_value = {"Authorization": "Bearer test-token"}
    return auth


def _partly_mapped() -> str:
    """Tool 94's answer for a report of which one visual of two maps."""
    return json.dumps(
        {
            "visual_mappings": [
                {
                    "visual_id": "v1",
                    "page_name": "Overview",
                    "visual_type": "barChart",
                    "chart_title": "Revenue by region",
                    "ucmv_view": "dev.sales.fact_sales_mv",
                    "dimensions": ["region"],
                    "measures": ["total_revenue"],
                    "sql": (
                        "SELECT region, MEASURE(total_revenue) "
                        "FROM dev.sales.fact_sales_mv GROUP BY region"
                    ),
                },
                {
                    "visual_id": "v2",
                    "page_name": "Overview",
                    "visual_type": "lineChart",
                    "chart_title": "Margin over time",
                    "ucmv_view": None,
                    "dimensions": [],
                    "measures": [],
                    "sql": None,
                },
            ],
            "dashboard_title": "Sales",
        }
    )


def test_a_partly_mapped_report_is_published_with_the_rest_listed(
    tmp_path: Path,
) -> None:
    tool = DatabricksDashboardCreatorTool(
        visual_mappings_json=_partly_mapped(),
        dashboard_title="Sales",
        parent_path="/Workspace/Shared/migration",
        warehouse_id="wh-1",
    )
    with (
        patch.object(tool, "_authenticate", return_value=_mock_auth()),
        patch.object(
            tool,
            "_api_request",
            side_effect=[
                (404, {}),  # no dashboard of that name in the folder
                (200, {"dashboard_id": "d-1"}),  # created
                (200, {}),  # published
            ],
        ),
    ):
        answer = json.loads(tool._run())

    assert answer["dashboard_id"] == "d-1" and answer["published"] is True
    assert answer["path"] == "/Workspace/Shared/migration/Sales.lvdash.json"
    statuses = {o["visual_id"]: o["status"] for o in answer["visual_outcomes"]}
    assert statuses["v2"] == "unmapped"
    assert statuses["v1"] != "unmapped"

    # The SDK writes the run's files from that answer, and the run passes.
    written = write_run_outputs(
        tmp_path,
        execution={"status": "COMPLETED", "result": json.dumps(answer)},
        history=[],
        traces=[],
    )
    assert written.tool_errors == ()
    coverage = (tmp_path / "coverage.md").read_text()
    assert coverage.startswith("# Sales")
    assert "v2" in coverage and "unmapped" in coverage
    info = dashboard_info(json.dumps(answer), [], written.files)
    assert info is not None
    assert info.path == "/Workspace/Shared/migration/Sales.lvdash.json"
    assert info.visuals == 2
    assert dict(info.by_status)["unmapped"] == 1
