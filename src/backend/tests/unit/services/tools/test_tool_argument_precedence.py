"""One precedence rule for the arguments of a tool call.

For every key: an argument the caller passed (not None) wins, then the value
configured on the tool (not None), then the argument schema's default. Keys a
tool declares *locked* (credentials, the workspace/dataset an admin configured)
take the configured value whenever one is set.

``BaseTool.run`` used to hand ``_run`` the schema dump WITH every default filled
in, so a tool could not tell "the agent asked for main" from "the agent said
nothing" and the default displaced the configured value. And two tools merged
``{**arguments, **configuration}`` with a configuration that always held every
key, so the agent's ``report_id`` was replaced by ``None``.
"""

from typing import Any, Optional
from unittest.mock import MagicMock, patch

from pydantic import BaseModel, Field

from src.services.tools.base import BaseTool, merge_tool_args

# --------------------------------------------------------------------------- base


class _Schema(BaseModel):
    target: str = Field("main")
    rows: Optional[int] = Field(10)
    query: Optional[str] = None


class _EchoTool(BaseTool):
    name: str = "echo"
    description: str = "echo"
    args_schema: type[BaseModel] = _Schema

    def _run(self, **kwargs: Any) -> Any:
        return kwargs


def test_run_passes_only_the_arguments_the_caller_set():
    assert _EchoTool().run() == {}
    assert _EchoTool().run(target="x") == {"target": "x"}


def test_run_still_coerces_the_arguments_it_passes():
    assert _EchoTool().run(rows="5") == {"rows": 5}


def test_merge_argument_beats_configuration_beats_schema_default():
    merged = merge_tool_args(
        {"target": "arg", "rows": None},
        {"target": "cfg", "rows": 3, "query": None},
        schema=_Schema,
    )
    assert merged == {"target": "arg", "rows": 3, "query": None}


def test_merge_falls_back_to_schema_default():
    assert merge_tool_args({}, {"target": None}, schema=_Schema) == {
        "target": "main",
        "rows": 10,
        "query": None,
    }


def test_merge_empty_configured_string_counts_as_not_configured():
    # seeded tool configurations hold "" for an unset id
    merged = merge_tool_args(
        {"dataset_id": "agent-ds"},
        {"dataset_id": "", "target": ""},
        schema=_Schema,
        locked={"dataset_id"},
    )
    assert merged["dataset_id"] == "agent-ds"
    assert merged["target"] == "main"


def test_merge_locked_key_keeps_the_configured_value():
    merged = merge_tool_args(
        {"workspace_id": "agent-ws", "dataset_id": "agent-ds"},
        {"workspace_id": "admin-ws", "dataset_id": None},
        locked={"workspace_id", "dataset_id"},
    )
    # configured -> configuration wins; not configured -> the argument is used
    assert merged == {"workspace_id": "admin-ws", "dataset_id": "agent-ds"}


# ------------------------------------------------------------------ Power BI tools

_CREDS = dict(
    workspace_id="W", dataset_id="D", tenant_id="T", client_id="C", client_secret="S"
)


def test_hierarchies_configured_target_survives_an_argument_less_call():
    from src.services.tools.powerbi_hierarchies_tool import PowerBIHierarchiesTool

    tool = PowerBIHierarchiesTool(
        **_CREDS, target_catalog="cfg_cat", target_schema="cfg_sch", include_hidden=True
    )
    with (
        patch.object(PowerBIHierarchiesTool, "_run_sync", return_value="ok"),
        patch.object(
            PowerBIHierarchiesTool, "_extract_hierarchies", new_callable=MagicMock
        ) as extract,
    ):
        tool.run()
    request = extract.call_args.kwargs["request"]
    assert (request.target_catalog, request.target_schema) == ("cfg_cat", "cfg_sch")
    assert request.include_hidden is True

    with (
        patch.object(PowerBIHierarchiesTool, "_run_sync", return_value="ok"),
        patch.object(
            PowerBIHierarchiesTool, "_extract_hierarchies", new_callable=MagicMock
        ) as extract,
    ):
        tool.run(target_catalog="agent_cat")
    assert extract.call_args.kwargs["request"].target_catalog == "agent_cat"


def test_field_parameters_agent_arguments_are_used():
    from src.services.tools.powerbi_field_parameters_calculation_groups_tool import (
        PowerBIFieldParametersCalculationGroupsTool as FP,
    )

    tool = FP(**_CREDS, target_catalog="cfg_cat")
    with (
        patch.object(FP, "_run_sync", return_value="ok"),
        patch.object(FP, "_extract_and_process", new_callable=MagicMock) as extract,
    ):
        tool.run(output_format="json", target_schema="agent_sch")
    kw = extract.call_args.kwargs
    assert kw["output_format"] == "json"
    assert kw["target_catalog"] == "cfg_cat"
    assert kw["target_schema"] == "agent_sch"


def test_field_parameters_dataset_stays_the_configured_one():
    from src.services.tools.powerbi_field_parameters_calculation_groups_tool import (
        PowerBIFieldParametersCalculationGroupsTool as FP,
    )

    tool = FP(**_CREDS)
    with (
        patch.object(FP, "_run_sync", return_value="ok"),
        patch.object(FP, "_extract_and_process", new_callable=MagicMock) as extract,
    ):
        tool._run(dataset_id="other", workspace_id="other")
    kw = extract.call_args.kwargs
    assert (kw["workspace_id"], kw["dataset_id"]) == ("W", "D")


def test_report_references_agent_report_id_is_used():
    from src.services.tools.powerbi_report_references_tool import (
        PowerBIReportReferencesTool as RR,
    )

    tool = RR(workspace_id="W", tenant_id="T", client_id="C", client_secret="S")
    with (
        patch.object(RR, "_run_sync", return_value="ok"),
        patch.object(
            RR, "_extract_report_references", new_callable=MagicMock
        ) as extract,
    ):
        assert (
            tool.run(report_id="R-agent", output_format="json", group_by="measure")
            == "ok"
        )
    kw = extract.call_args.kwargs
    assert kw["report_id"] == "R-agent"
    assert kw["output_format"] == "json"
    assert kw["group_by"] == "measure"


def test_report_references_configuration_applies_when_the_agent_is_silent():
    from src.services.tools.powerbi_report_references_tool import (
        PowerBIReportReferencesTool as RR,
    )

    tool = RR(
        workspace_id="W",
        dataset_id="D",
        access_token="t",
        output_format="json",
        group_by="table",
    )
    with (
        patch.object(RR, "_run_sync", return_value="ok"),
        patch.object(
            RR, "_extract_report_references", new_callable=MagicMock
        ) as extract,
    ):
        tool.run()
    kw = extract.call_args.kwargs
    assert (kw["output_format"], kw["group_by"]) == ("json", "table")


def test_dax_executor_configured_max_rows_and_format_apply():
    from src.services.tools import powerbi_dax_executor_tool as dxm

    async def fake_token(**_kw):
        return "tok"

    async def fake_query(self, *_a):
        return {
            "success": True,
            "data": [{"[x]": i} for i in range(50)],
            "columns": ["[x]"],
        }

    tool = dxm.PowerBIDaxExecutorTool(**_CREDS, max_rows=5, output_format="json")
    with (
        patch.object(dxm, "get_powerbi_access_token", fake_token),
        patch.object(dxm.PowerBIDaxExecutorTool, "_execute_dax_query", fake_query),
    ):
        out = tool.run(dax_query="EVALUATE x")
    assert out.lstrip().startswith("[")
    assert out.count('"[x]"') == 5


def test_measure_conversion_configured_uc_target_survives():
    from src.services.tools.measure_conversion_pipeline_tool import (
        MeasureConversionPipelineTool as M,
    )

    tool = M(
        inbound_connector="powerbi",
        outbound_format="uc_metrics",
        powerbi_semantic_model_id="D",
        powerbi_group_id="W",
        powerbi_tenant_id="T",
        powerbi_client_id="C",
        powerbi_client_secret="S",
        powerbi_include_hidden=True,
        uc_catalog="cfg_cat",
        uc_schema="cfg_sch",
    )
    with patch.object(tool._pipeline, "execute") as execute:
        execute.return_value = {"success": False, "errors": ["stop"]}
        tool.run()
    kw = execute.call_args.kwargs
    assert kw["outbound_params"]["catalog"] == "cfg_cat"
    assert kw["outbound_params"]["schema"] == "cfg_sch"
    assert kw["extract_params"]["include_hidden"] is True


def test_reconciliation_configured_dry_run_is_not_displaced_by_the_schema_default():
    """Same bug in another tool: schema ``dry_run=False`` beat a configured True."""
    from src.services.tools.ucmv_reconciliation_tool import UCMVReconciliationTool

    tool = UCMVReconciliationTool(dry_run=True)
    seen = {}

    def fake_reconcile(self, mappings, kwargs, dry_run):
        seen["dry_run"] = dry_run
        return {}

    with (
        patch.object(
            UCMVReconciliationTool, "_parse_mappings", return_value={"v": object()}
        ),
        patch.object(UCMVReconciliationTool, "_reconcile_all", fake_reconcile),
    ):
        tool.run(mapping="x")
    assert seen["dry_run"] is True
