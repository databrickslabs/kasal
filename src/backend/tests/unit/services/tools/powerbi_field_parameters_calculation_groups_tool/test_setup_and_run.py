"""PowerBIFieldParametersCalculationGroupsTool schema, init, placeholders and the _run paths."""

import json
from unittest.mock import patch

import pytest

from src.services.tools.powerbi_field_parameters_calculation_groups_tool import (
    PowerBIFieldParametersCalculationGroupsSchema,
    PowerBIFieldParametersCalculationGroupsTool,
)

from .support import ACCESS_TOKEN, DS_ID, WS_ID, make_tool


class TestPowerBIFieldParametersCalculationGroupsSchema:
    def test_constructs_with_no_args(self):
        # All remaining fields have defaults; plumbing comes from tool_configs.
        schema = PowerBIFieldParametersCalculationGroupsSchema()
        assert schema is not None

    def test_plumbing_fields_not_llm_fillable(self):
        """Connection/auth/LLM plumbing is injected via tool_configs (__init__),
        never exposed as LLM-fillable schema fields."""
        forbidden = {
            "client_secret",
            "password",
            "access_token",
            "llm_token",
            "api_key",
            "token",
            "tenant_id",
            "client_id",
            "username",
            "auth_method",
            "workspace_id",
            "dataset_id",
            "llm_workspace_url",
            "llm_model",
        }
        leaked = forbidden & set(
            PowerBIFieldParametersCalculationGroupsSchema.model_fields
        )
        assert not leaked, f"plumbing fields leaked into schema: {sorted(leaked)}"

    def test_target_catalog_default(self):
        schema = PowerBIFieldParametersCalculationGroupsSchema()
        assert schema.target_catalog == "main"

    def test_target_schema_default(self):
        schema = PowerBIFieldParametersCalculationGroupsSchema()
        assert schema.target_schema == "default"

    def test_no_translate_measures_option(self):
        # It was accepted but never used: the tool has no measure translation.
        assert "translate_measures" not in (
            PowerBIFieldParametersCalculationGroupsSchema.model_fields
        )

    def test_include_sql_translation_default(self):
        schema = PowerBIFieldParametersCalculationGroupsSchema()
        assert schema.include_sql_translation is True

    def test_include_metadata_tables_default(self):
        schema = PowerBIFieldParametersCalculationGroupsSchema()
        assert schema.include_metadata_tables is True

    def test_output_format_default(self):
        schema = PowerBIFieldParametersCalculationGroupsSchema()
        assert schema.output_format == "markdown"


class TestFieldParamsToolInit:
    def test_tool_name(self):
        tool = PowerBIFieldParametersCalculationGroupsTool()
        assert "Field Parameters" in tool.name or "Calculation Groups" in tool.name

    def test_tool_description_non_empty(self):
        tool = PowerBIFieldParametersCalculationGroupsTool()
        assert len(tool.description) > 20

    def test_args_schema_set(self):
        tool = PowerBIFieldParametersCalculationGroupsTool()
        assert tool.args_schema is PowerBIFieldParametersCalculationGroupsSchema

    def test_default_config_populated(self):
        tool = PowerBIFieldParametersCalculationGroupsTool(
            workspace_id=WS_ID, dataset_id=DS_ID, access_token=ACCESS_TOKEN
        )
        assert tool._default_config["workspace_id"] == WS_ID
        assert tool._default_config["dataset_id"] == DS_ID

    def test_placeholder_filtered_on_init(self):
        tool = PowerBIFieldParametersCalculationGroupsTool(
            workspace_id="{workspace_id}"
        )
        assert tool._default_config["workspace_id"] is None

    def test_unconfigured_target_is_left_to_the_schema_default(self):
        # The schema carries "main"/"default"; the config holds only what was set.
        tool = PowerBIFieldParametersCalculationGroupsTool()
        assert tool._default_config["target_catalog"] is None
        assert tool._default_config["target_schema"] is None

    def test_instance_id_assigned(self):
        tool = PowerBIFieldParametersCalculationGroupsTool()
        assert hasattr(tool, "_instance_id")
        assert len(tool._instance_id) == 8

    def test_instance_ids_unique(self):
        t1 = PowerBIFieldParametersCalculationGroupsTool()
        t2 = PowerBIFieldParametersCalculationGroupsTool()
        assert t1._instance_id != t2._instance_id


class TestFieldParamsResolvePlaceholder:
    def setup_method(self):
        self.tool = PowerBIFieldParametersCalculationGroupsTool()

    def test_non_string_returns_as_is(self):
        assert self.tool._resolve_placeholder(42, {}) == 42
        assert self.tool._resolve_placeholder(None, {}) is None

    def test_no_placeholder(self):
        assert self.tool._resolve_placeholder("static", {}) == "static"

    def test_single_placeholder_resolved(self):
        result = self.tool._resolve_placeholder("{ws_id}", {"ws_id": "abc"})
        assert result == "abc"

    def test_multi_placeholder_resolved(self):
        result = self.tool._resolve_placeholder(
            "{cat}.{sch}", {"cat": "main", "sch": "sales"}
        )
        assert result == "main.sales"

    def test_missing_key_left_as_is(self):
        result = self.tool._resolve_placeholder("{unknown}", {"other": "v"})
        assert result == "{unknown}"


class TestFieldParamsRunValidation:
    def test_missing_workspace_returns_error(self):
        tool = PowerBIFieldParametersCalculationGroupsTool(
            dataset_id=DS_ID, access_token=ACCESS_TOKEN
        )
        result = tool._run()
        assert "error" in result.lower() or "workspace_id" in result.lower()

    def test_missing_dataset_returns_error(self):
        tool = PowerBIFieldParametersCalculationGroupsTool(
            workspace_id=WS_ID, access_token=ACCESS_TOKEN
        )
        result = tool._run()
        assert "error" in result.lower() or "dataset_id" in result.lower()

    def test_unresolved_placeholder_returns_error(self):
        tool = PowerBIFieldParametersCalculationGroupsTool()
        result = tool._run(
            workspace_id="{workspace_id}",
            dataset_id=DS_ID,
            access_token=ACCESS_TOKEN,
        )
        assert "error" in result.lower() or "placeholder" in result.lower()

    @patch("src.services.tools.powerbi_auth_utils.validate_auth_config")
    def test_invalid_auth_returns_error(self, mock_validate):
        mock_validate.return_value = (False, "No credentials")
        tool = PowerBIFieldParametersCalculationGroupsTool(
            workspace_id=WS_ID, dataset_id=DS_ID
        )
        result = tool._run()
        assert "error" in result.lower()

    @patch(
        "src.services.tools.powerbi_auth_utils.validate_auth_config",
        return_value=(True, ""),
    )
    def test_valid_auth_calls_run_sync(self, _validate):
        tool = make_tool()
        with patch.object(tool, "_run_sync", return_value="extracted") as mock_sync:
            result = tool._run()
        mock_sync.assert_called_once()
        assert result == "extracted"

    @patch(
        "src.services.tools.powerbi_auth_utils.validate_auth_config",
        return_value=(True, ""),
    )
    def test_exception_returns_error_string(self, _validate):
        tool = make_tool()
        with patch.object(tool, "_run_sync", side_effect=Exception("failure")):
            result = tool._run()
        assert "error" in result.lower() or "failure" in result.lower()


class TestFieldParamsRunSync:
    def test_executes_coroutine(self):
        tool = PowerBIFieldParametersCalculationGroupsTool()

        async def coro():
            return "sync_result"

        result = tool._run_sync(coro())
        assert result == "sync_result"

    def test_propagates_exception(self):
        tool = PowerBIFieldParametersCalculationGroupsTool()

        async def coro():
            raise ValueError("bad")

        with pytest.raises(ValueError, match="bad"):
            tool._run_sync(coro())


class TestFieldParamsRunIntegration:
    @patch(
        "src.services.tools.powerbi_auth_utils.validate_auth_config",
        return_value=(True, ""),
    )
    def test_run_returns_run_sync_result(self, _validate):
        tool = make_tool()
        with patch.object(tool, "_run_sync", return_value="# markdown output"):
            result = tool._run()
        assert result == "# markdown output"

    @patch(
        "src.services.tools.powerbi_auth_utils.validate_auth_config",
        return_value=(True, ""),
    )
    def test_run_with_execution_inputs(self, _validate):
        tool = PowerBIFieldParametersCalculationGroupsTool(
            workspace_id="{ws}", dataset_id="{ds}", access_token=ACCESS_TOKEN
        )
        with patch.object(tool, "_run_sync", return_value="resolved result"):
            result = tool._run(execution_inputs={"ws": WS_ID, "ds": DS_ID})
        assert isinstance(result, str)

    @patch(
        "src.services.tools.powerbi_auth_utils.validate_auth_config",
        return_value=(True, ""),
    )
    def test_run_with_json_output_format(self, _validate):
        tool = make_tool(output_format="json")
        json_output = json.dumps({"field_parameters": [], "calculation_groups": []})
        with patch.object(tool, "_run_sync", return_value=json_output):
            result = tool._run()
        assert result == json_output
