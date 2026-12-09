"""The Dashboard Creator's extras through the tool: report definition input, bookmark pages,
drill-through filters, the screenshot comparison switch and the coverage report."""

import base64
import json
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, MagicMock, patch

from src.services.tools.dashboard_creator_utils import (
    extras,
    page_export,
    pbir_report,
    screenshots,
)
from src.services.tools.dashboard_creator_utils.pbir_report import report_tree
from src.services.tools.databricks_dashboard_creator_tool import (
    DatabricksDashboardCreatorSchema,
    DatabricksDashboardCreatorTool,
)

from .dashboard_creator_utils.report_fixture import mapper_output, report_definition
from .dashboard_creator_utils.test_screenshot_comparison import OTHER_PNG, FakePowerBI

POWERBI = {
    "tenant_id": "00000000-0000-0000-0000-000000000001",
    "client_id": "00000000-0000-0000-0000-000000000002",
    "client_secret": "s3cret-value",
    "workspace_id": "11111111-1111-1111-1111-111111111111",
    "report_id": "22222222-2222-2222-2222-222222222222",
}


def _run(tool, **kwargs):
    """Run the tool against a fake Lakeview API; returns (output, posted dashboard)."""
    auth = MagicMock()
    auth.workspace_url = "https://test.azuredatabricks.net"
    auth.get_headers.return_value = {"Authorization": "Bearer test-token"}
    requests = MagicMock()
    responses = []
    for status, body in (
        (200, {"dashboards": []}),
        (201, {"dashboard_id": "dash-001"}),
        (200, {}),
    ):
        response = MagicMock(status_code=status, text="")
        response.json.return_value = body
        responses.append(response)
    requests.request.side_effect = responses
    with (
        patch.object(tool, "_authenticate", return_value=auth),
        patch.dict("sys.modules", {"requests": requests}),
    ):
        output = json.loads(tool._run(**kwargs))
    created = requests.request.call_args_list[1]
    posted = json.loads(created.kwargs["json"]["serialized_dashboard"])
    return output, posted


def _tool(**config):
    return DatabricksDashboardCreatorTool(
        visual_mappings_json=json.dumps(mapper_output()), warehouse_id="wh-1", **config
    )


def test_the_new_options_have_no_schema_default_and_are_stored_from_the_configuration():
    schema = DatabricksDashboardCreatorSchema()
    for name in (
        "report_definition_json",
        "bookmark_pages",
        "bookmark_mode",
        "drillthrough_pages",
        "screenshot_comparison",
    ):
        assert getattr(schema, name) is None
    for secret in (
        "client_secret",
        "access_token",
        "password",
        "lakeview_page_images_json",
    ):
        assert (
            secret not in DatabricksDashboardCreatorSchema.model_fields
        )  # not for an agent to fill
    tool = _tool(screenshot_comparison=True, vision_model="some-model", **POWERBI)
    assert tool._default_config["screenshot_comparison"] is True
    assert tool._default_config["vision_model"] == "some-model"
    assert tool._default_config["client_secret"] == "s3cret-value"


def test_without_a_report_definition_nothing_is_fetched_and_the_dashboard_is_as_before():
    with patch.object(pbir_report, "fetch_report_tree", new=AsyncMock()) as fetch:
        output, posted = _run(_tool())

    fetch.assert_not_called()
    assert [p["displayName"] for p in posted["pages"]] == ["Sales", "Product detail"]
    assert output["feature_outcomes"] == [] and output["feature_coverage"]["total"] == 0
    assert output["report_definition"]["available"] is False
    assert "report_definition_json" in output["report_definition"]["reason"]
    assert "screenshot_comparison" not in output  # off by default


def test_the_report_definition_adds_bookmark_pages_and_the_drillthrough_filter():
    output, posted = _run(_tool(report_definition_json=json.dumps(report_definition())))

    titles = [p["displayName"] for p in posted["pages"]]
    assert titles[:2] == ["Sales", "Product detail"]
    assert set(titles[2:]) == {
        "West since 2024",
        "Bikes focus",
        "Bars for North",
        "Since 2024",
    }
    assert output["page_count"] == 6
    assert output["report_definition"] == {
        "available": True,
        "source": "report_definition_json",
    }
    assert output["feature_coverage"]["by_feature"]["drillthrough"] == {
        "drill_through": 1,
        "unsupported": 1,
    }
    detail = next(p for p in posted["pages"] if p["displayName"] == "Product detail")
    assert detail["layout"][0]["widget"]["name"] == "f_Product_detail_category"
    statuses = {f["name"]: f["status"] for f in output["feature_outcomes"]}
    assert (
        statuses["Since 2024"] == "page_copy"
        and statuses["Hide table"] == "unsupported"
    )
    sales = next(row for row in output["page_coverage"] if row["page"] == "Sales")
    assert sales["visuals"] == 5 and len(sales["features"]) == 9
    # the per-visual coverage is the one of the plain build
    plain, _ = _run(_tool())
    assert output["visual_coverage"] == plain["visual_coverage"]
    assert output["visual_outcomes"] == plain["visual_outcomes"]
    # and the same content as markdown, for the migration report
    assert "## Dashboard Rebuild Coverage" in output["coverage_report"]
    assert (
        "| bookmark | Since 2024 | Sales | page_copy | Since 2024 |"
        in output["coverage_report"]
    )


def test_bookmark_mode_picks_preset_filters_or_the_static_copy():
    definition = json.dumps(report_definition())
    tool = _tool(report_definition_json=definition, bookmark_mode="filter_defaults")
    output, posted = _run(tool)
    notes = {f["name"]: f["note"] for f in output["feature_outcomes"]}
    assert "interactive copy of 'Sales'" in notes["Bikes focus"]
    bikes = next(p for p in posted["pages"] if p["displayName"] == "Bikes focus")
    assert "defaultSelection" in bikes["layout"][0]["widget"]["spec"]["selection"]

    # The static copy is the default: a pre-set filter that did not apply would
    # show unfiltered data under the bookmark's name.
    for mode in (None, "static_copy", " Static_Copy ", "something else"):
        options = {} if mode is None else {"bookmark_mode": mode}
        tool = _tool(report_definition_json=definition, **options)
        output, posted = _run(tool)
        notes = {f["name"]: f["note"] for f in output["feature_outcomes"]}
        assert "fixed in its datasets" in notes["Bikes focus"]
        assert "defaultSelection" not in json.dumps(posted)


def test_the_views_dimensions_come_from_the_mapper_output():
    mapped = mapper_output()
    mapped["view_dimensions"] = {
        "main.shop.ucm_orders": ["region", "year", "category", "manager"]
    }
    tool = DatabricksDashboardCreatorTool(
        visual_mappings_json=json.dumps(mapped),
        warehouse_id="wh-1",
        report_definition_json=json.dumps(report_definition()),
    )
    output, posted = _run(tool)
    statuses = {f["name"]: f["status"] for f in output["feature_outcomes"]}
    assert statuses["One manager"] == "partial"
    assert "One manager" in [p["displayName"] for p in posted["pages"]]
    # a bare list of mappings (no mapper output around it) still builds
    assert extras.view_dimensions(json.dumps(mapped["visual_mappings"])) == {}
    assert extras.view_dimensions("not json") == {}


def test_an_argument_overrides_the_configured_switches():
    tool = _tool(report_definition_json=json.dumps(report_definition()))
    output, posted = _run(tool, bookmark_pages=False, drillthrough_pages="false")
    assert output["feature_outcomes"] == [] and len(posted["pages"]) == 2

    tool = _tool(
        report_definition_json=json.dumps(report_definition()), bookmark_pages=False
    )
    output, _ = _run(tool)
    assert {f["feature"] for f in output["feature_outcomes"]} == {"drillthrough"}


def test_a_definition_that_holds_no_parts_is_reported():
    output, posted = _run(_tool(report_definition_json='{"something": "else"}'))
    assert (
        output["report_definition"]["reason"]
        == "report_definition_json holds no report definition parts"
    )
    assert len(posted["pages"]) == 2


def test_the_definition_is_fetched_from_fabric_with_the_configured_identity():
    tree = report_tree(report_definition())
    with patch.object(
        pbir_report, "fetch_report_tree", new=AsyncMock(return_value=(tree, ""))
    ) as fetch:
        output, posted = _run(_tool(**POWERBI))

    config, workspace, report = fetch.call_args.args
    assert (workspace, report) == (POWERBI["workspace_id"], POWERBI["report_id"])
    assert config["client_secret"] == "s3cret-value"
    assert output["report_definition"] == {"available": True, "source": "fabric"}
    assert len(posted["pages"]) == 6
    assert "s3cret-value" not in json.dumps(output)


def test_a_failed_fetch_is_a_reason_and_the_dashboard_is_still_built():
    failed = AsyncMock(
        return_value=(report_tree(None), "report definition not read: RuntimeError")
    )
    with patch.object(pbir_report, "fetch_report_tree", new=failed):
        output, posted = _run(_tool(**POWERBI))
    assert output["status"] == "created" and len(posted["pages"]) == 2
    assert (
        output["report_definition"]["reason"]
        == "report definition not read: RuntimeError"
    )


async def test_fetch_errors_do_not_escape_or_leak():
    with patch(
        "src.services.tools.powerbi_auth_utils.get_powerbi_access_token_from_config",
        new=AsyncMock(side_effect=Exception("secret s3cret-value rejected")),
    ):
        tree, reason = await pbir_report.fetch_report_tree(
            POWERBI, POWERBI["workspace_id"], POWERBI["report_id"]
        )
    assert not tree and reason == "report definition not read: Exception"


def test_the_screenshot_comparison_is_off_by_default():
    with patch.object(extras, "run_comparison") as compare:
        output, _ = _run(
            _tool(report_definition_json=json.dumps(report_definition()), **POWERBI)
        )
    compare.assert_not_called()
    assert "screenshot_comparison" not in output


def test_the_comparison_runs_after_publish_and_only_adds_to_the_report():
    images = {"Sales": base64.b64encode(OTHER_PNG).decode()}
    fake = FakePowerBI()

    @asynccontextmanager
    async def client(**_kwargs):
        yield fake

    reply = {
        "content": json.dumps(
            {
                "summary": "s",
                "differences": [
                    {"kind": "missing_visual", "visual": "Map", "detail": "absent"}
                ],
            }
        )
    }
    definition = json.dumps(report_definition())
    with (
        patch.object(screenshots, "_token", new=AsyncMock(return_value="token")),
        patch.object(screenshots.httpx, "AsyncClient", new=client),
        patch.object(page_export, "_POLL_INTERVAL_S", 0),
        patch(
            "src.services.llm.manager.LLMManager.completion_with_usage",
            new=AsyncMock(return_value=reply),
        ) as model,
    ):
        tool = _tool(
            report_definition_json=definition,
            screenshot_comparison=True,
            lakeview_page_images_json=json.dumps(images),
            vision_model="vision-model",
            **POWERBI,
        )
        output, posted = _run(tool)
        plain, plain_posted = _run(_tool(report_definition_json=definition))

    assert (
        posted == plain_posted
    )  # the dashboard is the same with and without the comparison
    assert model.await_args.kwargs["model"] == "vision-model"
    # page ids come from the definition; the hidden detail page is exported, the tooltip page is not
    # (one export job for both pages)
    assert [sorted(job) for job in fake.jobs.values()] == [["p_detail", "p_sales"]]
    pages = {p["page"]: p for p in output["screenshot_comparison"]["pages"]}
    assert pages["Sales"]["status"] == "compared"
    assert pages["Sales"]["differences"] == [
        {"kind": "missing_visual", "visual": "Map", "detail": "absent"}
    ]
    assert pages["Product detail"]["status"] == "not_compared"
    assert pages["Product detail"]["reason"] == screenshots.NO_LAKEVIEW_IMAGE
    assert output["screenshot_comparison"]["summary"]["compared"] == 1
    rows = {row["page"]: row for row in output["page_coverage"]}
    assert rows["Sales"]["screenshot"] == {
        "status": "compared",
        "reason": "",
        "differences": 1,
    }
    assert "| Sales | missing_visual | Map | absent |" in output["coverage_report"]
    assert "s3cret-value" not in json.dumps(output)


def test_a_comparison_without_power_bi_ids_is_one_reasoned_entry():
    output, _ = _run(_tool(screenshot_comparison="true"))
    [entry] = output["screenshot_comparison"]["pages"]
    assert (
        entry["status"] == "not_compared"
        and "workspace_id and report_id" in entry["reason"]
    )
    assert output["status"] == "created"
