"""GenieSpaceGeneratorTool schema, init, and the warehouse/auth/SSRF/API-error guards."""

import json
from unittest.mock import MagicMock, patch

from src.services.tools.genie_space_generator_tool import (
    GenieSpaceGeneratorSchema,
    GenieSpaceGeneratorTool,
)

from .support import SAMPLE_JOIN_SPECS, SAMPLE_UCMV_OUTPUT, mock_auth, run_tool


class TestGenieSpaceGeneratorSchema:
    def test_all_fields_optional(self):
        schema = GenieSpaceGeneratorSchema()
        assert schema.ucmv_output is None
        assert schema.space_title is None
        assert schema.catalog is None
        assert schema.schema_name is None
        assert schema.warehouse_id is None
        assert schema.additional_tables is None
        assert schema.text_instructions is None
        assert schema.join_specs_json is None
        assert schema.sample_questions is None
        assert schema.sql_expressions_json is None
        assert schema.sql_measures_json is None
        assert schema.sql_filters_json is None
        assert schema.example_sqls_json is None

    def test_ucmv_output_field(self):
        schema = GenieSpaceGeneratorSchema(ucmv_output=SAMPLE_UCMV_OUTPUT)
        assert schema.ucmv_output == SAMPLE_UCMV_OUTPUT

    def test_space_title_field(self):
        schema = GenieSpaceGeneratorSchema(space_title="My Space")
        assert schema.space_title == "My Space"

    def test_sample_questions_field(self):
        schema = GenieSpaceGeneratorSchema(sample_questions="Q1\nQ2\nQ3")
        assert schema.sample_questions == "Q1\nQ2\nQ3"

    def test_join_specs_json_field(self):
        schema = GenieSpaceGeneratorSchema(join_specs_json=SAMPLE_JOIN_SPECS)
        assert schema.join_specs_json == SAMPLE_JOIN_SPECS


class TestGenieSpaceGeneratorToolInit:
    def test_tool_name(self):
        tool = GenieSpaceGeneratorTool()
        assert tool.name == "Genie Space Generator"

    def test_description_present(self):
        tool = GenieSpaceGeneratorTool()
        assert "Genie Space" in tool.description

    def test_ucmv_output_always_in_default_config(self):
        """ucmv_output must always be in _default_config for flow injection check."""
        tool = GenieSpaceGeneratorTool()
        assert "ucmv_output" in tool._default_config

    def test_static_config_stored_on_init(self):
        tool = GenieSpaceGeneratorTool(
            space_title="Test Space",
            catalog="main",
            schema_name="metrics",
            warehouse_id="abc123",
        )
        assert tool._default_config["space_title"] == "Test Space"
        assert tool._default_config["catalog"] == "main"
        assert tool._default_config["warehouse_id"] == "abc123"

    def test_ucmv_output_stored_when_provided(self):
        tool = GenieSpaceGeneratorTool(ucmv_output=SAMPLE_UCMV_OUTPUT)
        assert tool._default_config["ucmv_output"] == SAMPLE_UCMV_OUTPUT

    def test_idempotent_description(self):
        tool = GenieSpaceGeneratorTool()
        desc_lower = tool.description.lower()
        assert "idempotent" in desc_lower or "patches" in desc_lower


class TestMissingWarehouseId:
    def test_missing_warehouse_id_returns_error(self):
        tool = GenieSpaceGeneratorTool()
        result = tool._run(space_title="Test", catalog="main", schema_name="m")
        data = json.loads(result)
        assert "error" in data
        assert "warehouse_id" in data["error"]

    def test_empty_warehouse_id_returns_error(self):
        tool = GenieSpaceGeneratorTool()
        result = tool._run(
            space_title="Test", catalog="main", schema_name="m", warehouse_id=""
        )
        data = json.loads(result)
        assert "error" in data


class TestAuthFailure:
    def test_auth_exception_returns_error(self):
        tool = GenieSpaceGeneratorTool()
        with patch.object(
            tool, "_authenticate", side_effect=RuntimeError("No credentials configured")
        ):
            result = tool._run(warehouse_id="wh-123", ucmv_output=SAMPLE_UCMV_OUTPUT)
        data = json.loads(result)
        assert "error" in data
        assert "Authentication" in data["error"]

    def test_auth_none_returns_error(self):
        tool = GenieSpaceGeneratorTool()
        with patch.object(tool, "_authenticate", return_value=None):
            result = tool._run(warehouse_id="wh-123", ucmv_output=SAMPLE_UCMV_OUTPUT)
        data = json.loads(result)
        assert "error" in data
        assert "no auth context" in data["error"].lower()


class TestSsrfProtection:
    def test_trusted_cloud_host_passes(self):
        tool = GenieSpaceGeneratorTool()
        result = run_tool(
            tool,
            auth=mock_auth("https://my-workspace.cloud.databricks.com"),
            warehouse_id="wh-123",
            space_title="Test",
            catalog="main",
            schema_name="m",
        )
        data = json.loads(result)
        assert "Untrusted" not in data.get("error", "")

    def test_trusted_azure_host_passes(self):
        tool = GenieSpaceGeneratorTool()
        result = run_tool(
            tool,
            auth=mock_auth("https://adb-123456.7.azuredatabricks.net"),
            warehouse_id="wh-123",
            space_title="Test",
            catalog="main",
            schema_name="m",
        )
        data = json.loads(result)
        assert "Untrusted" not in data.get("error", "")

    def test_untrusted_host_blocked(self):
        tool = GenieSpaceGeneratorTool()
        result = run_tool(
            tool,
            auth=mock_auth("https://evil.example.com"),
            ucmv_output=SAMPLE_UCMV_OUTPUT,
            warehouse_id="wh-123",
            space_title="Test",
            catalog="main",
            schema_name="m",
        )
        data = json.loads(result)
        assert "error" in data
        assert "Untrusted" in data["error"]

    def test_localhost_blocked(self):
        tool = GenieSpaceGeneratorTool()
        result = run_tool(
            tool,
            auth=mock_auth("https://localhost:8080"),
            warehouse_id="wh-123",
        )
        data = json.loads(result)
        assert "error" in data

    def test_invalid_url_returns_error(self):
        tool = GenieSpaceGeneratorTool()
        auth = MagicMock()
        auth.workspace_url = ""
        auth.get_headers.return_value = {}
        with patch.object(tool, "_authenticate", return_value=auth):
            result = tool._run(warehouse_id="wh-123")
        data = json.loads(result)
        assert "error" in data


class TestApiErrors:
    def _run_with_http_error(self, post_status):
        tool = GenieSpaceGeneratorTool()
        mock_requests = MagicMock()
        list_resp = MagicMock()
        list_resp.status_code = 200
        list_resp.json.return_value = {"spaces": []}
        mock_requests.get.return_value = list_resp
        post_resp = MagicMock()
        post_resp.status_code = post_status
        post_resp.text = f"HTTP {post_status} error"
        post_resp.json.return_value = {}
        mock_requests.post.return_value = post_resp
        return run_tool(
            tool,
            mock_requests,
            ucmv_output=SAMPLE_UCMV_OUTPUT,
            warehouse_id="wh-123",
            space_title="Test",
            catalog="main",
            schema_name="metrics",
        )

    def test_400_returns_error(self):
        result = self._run_with_http_error(400)
        data = json.loads(result)
        assert "error" in data
        assert "400" in data["error"]

    def test_403_returns_error(self):
        result = self._run_with_http_error(403)
        data = json.loads(result)
        assert "error" in data

    def test_500_returns_error(self):
        result = self._run_with_http_error(500)
        data = json.loads(result)
        assert "error" in data
        assert "500" in data["error"]

    def test_requests_connection_error(self):
        tool = GenieSpaceGeneratorTool()
        mock_requests = MagicMock()
        mock_requests.get.side_effect = ConnectionError("Network unreachable")
        result = run_tool(
            tool,
            mock_requests,
            ucmv_output=SAMPLE_UCMV_OUTPUT,
            warehouse_id="wh-123",
            space_title="Test",
            catalog="main",
            schema_name="metrics",
        )
        data = json.loads(result)
        assert "error" in data
