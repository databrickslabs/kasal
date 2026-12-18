"""Unit tests for UCMVDriftMonitorTool — input validation and I/O wiring.

The drift logic itself is covered in metric_view_utils/drift/test_drift_core.py; here
extraction, Databricks SQL and the generator are mocked at the tool's seams.
"""

import json
from unittest.mock import patch

import pytest

from src.services.tools.ucmv_drift_monitor_tool import UCMVDriftMonitorTool

BASELINE = "version: 1.1\nsource: c.s.fact\nmeasures:\n  - name: revenue\n    expr: SUM(source.amount)\n    comment: 'PBI: Revenue'"


def _tool(**overrides):
    cfg = {
        "ucmv_names": "c.s.mv_sales",
        "warehouse_id": "wh-1",
        "workspace_id": "ws",
        "dataset_id": "ds",
        "tenant_id": "t",
        "client_id": "id",
        "client_secret": "secret",
        "admin_client_id": "aid",
        "admin_client_secret": "asecret",
        "llm_compare_legacy": False,
    }
    cfg.update(overrides)
    return UCMVDriftMonitorTool(**cfg)


def _describe(statement):
    doc = {"type": "METRIC_VIEW", "view_text": BASELINE}
    return {"success": True, "data": {"result": {"data_array": [[json.dumps(doc)]]}}}


def test_requires_view_names():
    out = json.loads(_tool(ucmv_names="")._run())
    assert out["drift_monitor"] is True
    assert "ucmv_names is required" in out["error"]


def test_rejects_malformed_view_names():
    out = json.loads(_tool(ucmv_names="just_a_view")._run())
    assert "not catalog.schema.view" in out["error"]


def test_requires_warehouse():
    out = json.loads(_tool(warehouse_id="")._run())
    assert "warehouse_id is required" in out["error"]


def test_empty_agent_kwargs_do_not_shadow_form_values():
    tool = _tool()
    with patch.object(
        UCMVDriftMonitorTool, "_extract", return_value={"error": "boom"}
    ) as ex:
        out = json.loads(tool._run(ucmv_names="", warehouse_id=""))
    assert ex.called
    assert "extraction failed: boom" in out["error"]


def test_extraction_uses_view_catalog_and_no_warehouse():
    tool = _tool()
    with patch(
        "src.services.tools.pipeline_config_generator_tool.PipelineConfigGeneratorTool"
    ) as cg:
        cg.return_value._run.return_value = json.dumps({"error": "stop"})
        tool._run()
    kwargs = cg.call_args.kwargs
    assert kwargs["catalog"] == "c" and kwargs["schema_name"] == "s"
    assert "warehouse_id" not in kwargs  # extraction stays the LLM-free path
    assert kwargs["client_secret"] == "secret"


def test_full_run_wires_report():
    tool = _tool()
    extraction = {
        "measures_json": [
            {
                "measure_name": "Revenue",
                "original_name": "Revenue",
                "dax_expression": "SUM(S[Amount])",
                "proposed_allocation": "Fact",
            }
        ],
        "summary": {"measures_extracted": 1, "dax_degraded": False},
        "warnings": ["config-gen note"],
    }
    with (
        patch.object(UCMVDriftMonitorTool, "_extract", return_value=extraction),
        patch.object(UCMVDriftMonitorTool, "_sql_fn", return_value=_describe),
    ):
        out = json.loads(tool._run())
    assert out["summary"]["views_checked"] == 1
    # legacy (untagged fingerprint) measure, LLM check disabled → stays unverified
    assert out["summary"]["legacy_unverified"] == 1
    assert out["semantic_check"]["enabled"] is False
    assert out["pbi"]["dataset_id"] == "ds"
    assert "config-gen note" in out["warnings"]


def test_degraded_dax_adds_warning_first():
    tool = _tool()
    extraction = {"measures_json": [], "summary": {"dax_degraded": True}}
    with (
        patch.object(UCMVDriftMonitorTool, "_extract", return_value=extraction),
        patch.object(UCMVDriftMonitorTool, "_sql_fn", return_value=_describe),
    ):
        out = json.loads(tool._run())
    assert out["warnings"][0].startswith("Power BI returned bare DAX")


def test_connection_failure_is_reported():
    tool = _tool()
    with (
        patch.object(
            UCMVDriftMonitorTool, "_extract", return_value={"measures_json": []}
        ),
        patch.object(
            UCMVDriftMonitorTool, "_sql_fn", side_effect=RuntimeError("auth failed")
        ),
    ):
        out = json.loads(tool._run())
    assert "cannot connect to Databricks: auth failed" in out["error"]


def test_registered_in_tool_factory():
    from src.services.tools import tool_factory

    assert tool_factory.UCMVDriftMonitorTool is UCMVDriftMonitorTool


# ---------------------------------------------------------------------------
# Configured options against arguments (through run(), as the executor calls it)
# ---------------------------------------------------------------------------
_LLM = object()  # stands for the completion function handed to the drift check


def _as_an_agent(configured: dict, **arguments: object) -> dict:
    """What the drift check and the semantic sync were given, called through ``run()``.

    ``run()`` validates the arguments against the schema and passes the result
    on with the schema's defaults filled in; ``_run()`` alone skips that step,
    which is where a configured option used to be lost.
    """
    tool = _tool(**{"llm_compare_legacy": None, **configured})
    with (
        patch.object(UCMVDriftMonitorTool, "_extract", return_value={"summary": {}}),
        patch.object(UCMVDriftMonitorTool, "_sql_fn", return_value=_describe),
        patch.object(UCMVDriftMonitorTool, "_complete_fn", return_value=_LLM),
        patch(
            "src.services.tools.metric_view_utils.drift.run_drift_check",
            return_value={"warnings": []},
        ) as drift,
        patch(
            "src.services.tools.metric_view_utils.drift.semantic_step.run_semantic_sync",
            return_value={},
        ) as sync,
    ):
        answer = json.loads(tool.run(**arguments))
    assert "error" not in answer
    return {
        "llm_compare_legacy": drift.call_args.kwargs["complete_fn"] is _LLM,
        "apply_suspected_changes": drift.call_args.kwargs["apply_suspected_changes"],
        "semantic_proposals": sync.call_args.kwargs["complete_fn"] is _LLM,
    }


def test_with_nothing_configured_or_passed_the_defaults_hold():
    assert _as_an_agent({}) == {
        "llm_compare_legacy": True,
        "apply_suspected_changes": False,
        "semantic_proposals": True,
    }


@pytest.mark.parametrize("option", ["llm_compare_legacy", "semantic_proposals"])
def test_an_llm_switch_is_the_argument_then_the_configuration_then_on(option):
    assert _as_an_agent({option: False})[option] is False
    assert _as_an_agent({option: False}, **{option: True})[option] is True
    assert _as_an_agent({option: True}, **{option: False})[option] is False
    assert _as_an_agent({}, **{option: False})[option] is False


def test_configured_apply_suspected_changes_holds_when_the_agent_omits_it():
    applied = _as_an_agent({"apply_suspected_changes": True})

    assert applied["apply_suspected_changes"] is True


def test_a_configured_show_only_cannot_be_turned_into_apply_by_an_argument():
    """Configuration is a lock in the safe direction: a suspected change replaces
    a verified measure in the YAML handed to the deployer, so "show, don't apply"
    set by a person is not the agent's to lift."""
    shown = _as_an_agent(
        {"apply_suspected_changes": False}, apply_suspected_changes=True
    )

    assert shown["apply_suspected_changes"] is False


def test_an_argument_can_hold_back_what_the_configuration_applies():
    shown = _as_an_agent(
        {"apply_suspected_changes": True}, apply_suspected_changes=False
    )

    assert shown["apply_suspected_changes"] is False


def test_with_nothing_configured_the_argument_decides_apply_suspected_changes():
    assert _as_an_agent({}, apply_suspected_changes=True)["apply_suspected_changes"]


def test_the_generator_call_reads_like_the_deployed_views():
    """Read mode, the layer namespace and the views columns override the extraction."""
    captured = {}

    class _Generator:
        def __init__(self, **cfg):
            captured.update(cfg)

        def _run(self):
            return "{}"

    extraction = {
        "proposed_config": {"join_key_map": {}, "read_from_source_layer": False}
    }
    overrides = {
        "config": {"read_from_source_layer": True, "source_layer_naming": "src_prefix"},
        "catalog": "layer_cat",
        "schema_name": "layer_schema",
        "source_columns_json": '{"FT_QSE": []}',
    }
    with patch(
        "src.services.tools.uc_metric_view_generator_tool.UCMetricViewGeneratorTool",
        _Generator,
    ):
        gen = _tool()._generate_fn(lambda key: None, extraction, "c", "s")
        gen([], overrides)

        config = json.loads(captured["config_json"])
        assert config["read_from_source_layer"] is True
        assert config["join_key_map"] == {}
        assert (captured["catalog"], captured["schema_name"]) == (
            "layer_cat",
            "layer_schema",
        )
        assert captured["source_columns_json"] == '{"FT_QSE": []}'

        captured.clear()
        gen([], {})
        assert (captured["catalog"], captured["schema_name"]) == ("c", "s")
        assert "source_columns_json" not in captured
