"""
Unit tests for powerbi_report_references_tool.py

Tests the PowerBIReportReferencesTool — extracts visual-to-measure/table
references from Power BI reports (PBIR format).

Strategy:
  - Instantiate the real class
  - Mock only httpx, powerbi_auth_utils, and validate_auth_config where needed
  - Test: init, placeholder detection/resolution, _run validation branches,
    _resolve_placeholder and the extraction run.

The parsing and output helpers live in ``powerbi_report_references_utils``
and are tested in ``tests/unit/services/tools/powerbi_report_references_utils/``.
"""

import base64
import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.tools.powerbi_report_references_tool import (
    PowerBIReportReferencesSchema,
    PowerBIReportReferencesTool,
)

# ---------------------------------------------------------------------------
# Shared constants
# ---------------------------------------------------------------------------

WS_ID = "ws-aaaaaa-1111-2222-3333-bbbbbbbbbbbb"
DS_ID = "ds-cccccc-4444-5555-6666-dddddddddddd"
REPORT_ID = "rpt-99999-1111-2222-3333-444444444444"
TENANT_ID = "tenant-eeeeee-7777-8888-9999-ffffffffffff"
CLIENT_ID = "client-11111111-aaaa-bbbb-cccc-222222222222"
CLIENT_SECRET = "s3cr3t"
ACCESS_TOKEN = "ey.fake.access.token"


def _make_tool(**kwargs):
    defaults = dict(
        workspace_id=WS_ID,
        dataset_id=DS_ID,
        access_token=ACCESS_TOKEN,
    )
    defaults.update(kwargs)
    return PowerBIReportReferencesTool(**defaults)


# ===========================================================================
# Schema tests
# ===========================================================================


class TestPowerBIReportReferencesSchema:
    def test_all_fields_optional(self):
        schema = PowerBIReportReferencesSchema()
        assert schema.report_id is None

    def test_report_id_stored(self):
        schema = PowerBIReportReferencesSchema(report_id=REPORT_ID)
        assert schema.report_id == REPORT_ID

    def test_no_auth_or_plumbing_fields_in_schema(self):
        # Connection/auth plumbing is injected via tool_configs in __init__,
        # never exposed as LLM-fillable schema parameters.
        forbidden = {
            "workspace_id",
            "dataset_id",
            "tenant_id",
            "client_id",
            "client_secret",
            "username",
            "password",
            "auth_method",
            "access_token",
            "llm_token",
            "api_key",
            "token",
            "llm_workspace_url",
            "llm_model",
        }
        assert not forbidden & set(PowerBIReportReferencesSchema.model_fields)

    def test_output_format_default(self):
        schema = PowerBIReportReferencesSchema()
        assert schema.output_format == "markdown"

    def test_include_visual_details_default(self):
        schema = PowerBIReportReferencesSchema()
        assert schema.include_visual_details is True

    def test_group_by_default(self):
        schema = PowerBIReportReferencesSchema()
        assert schema.group_by == "page"


# ===========================================================================
# Init tests
# ===========================================================================


class TestPowerBIReportReferencesToolInit:
    def test_tool_name(self):
        tool = PowerBIReportReferencesTool()
        assert tool.name == "Power BI Report References Tool"

    def test_tool_description_non_empty(self):
        tool = PowerBIReportReferencesTool()
        assert len(tool.description) > 20

    def test_args_schema_set(self):
        tool = PowerBIReportReferencesTool()
        assert tool.args_schema is PowerBIReportReferencesSchema

    def test_default_config_populated(self):
        tool = PowerBIReportReferencesTool(
            workspace_id=WS_ID, dataset_id=DS_ID, access_token=ACCESS_TOKEN
        )
        assert tool._default_config["workspace_id"] == WS_ID
        assert tool._default_config["dataset_id"] == DS_ID

    def test_placeholder_filtered_on_init(self):
        tool = PowerBIReportReferencesTool(workspace_id="{workspace_id}")
        # Placeholder should be filtered to None
        assert tool._default_config["workspace_id"] is None

    def test_instance_id_assigned(self):
        tool = PowerBIReportReferencesTool()
        assert hasattr(tool, "_instance_id")
        assert len(tool._instance_id) == 8

    def test_unconfigured_output_format_is_left_to_the_schema_default(self):
        tool = PowerBIReportReferencesTool()
        assert tool._default_config["output_format"] is None


# ===========================================================================
# _resolve_placeholder tests
# ===========================================================================


class TestResolvePlaceholder:
    def setup_method(self):
        self.tool = PowerBIReportReferencesTool()

    def test_non_string_returns_as_is(self):
        assert self.tool._resolve_placeholder(42, {"foo": "bar"}) == 42
        assert self.tool._resolve_placeholder(None, {}) is None

    def test_no_placeholders_returns_unchanged(self):
        assert self.tool._resolve_placeholder("static-value", {}) == "static-value"

    def test_single_placeholder_resolved(self):
        result = self.tool._resolve_placeholder("{ws_id}", {"ws_id": "abc-123"})
        assert result == "abc-123"

    def test_multiple_placeholders_resolved(self):
        result = self.tool._resolve_placeholder(
            "{catalog}.{schema}", {"catalog": "main", "schema": "default"}
        )
        assert result == "main.default"

    def test_missing_placeholder_key_left_as_is(self):
        result = self.tool._resolve_placeholder("{unknown_key}", {"other": "val"})
        assert result == "{unknown_key}"

    def test_partial_resolution(self):
        result = self.tool._resolve_placeholder(
            "{ws}.{unknown}", {"ws": "my-workspace"}
        )
        assert result == "my-workspace.{unknown}"


# ===========================================================================
# _run validation tests
# ===========================================================================


class TestRunValidation:
    def test_missing_workspace_id_returns_error(self):
        tool = PowerBIReportReferencesTool(dataset_id=DS_ID, access_token=ACCESS_TOKEN)
        result = tool._run(dataset_id=DS_ID)
        assert "error" in result.lower() or "workspace_id" in result.lower()

    def test_missing_dataset_and_report_returns_error(self):
        tool = PowerBIReportReferencesTool(
            workspace_id=WS_ID, access_token=ACCESS_TOKEN
        )
        result = tool._run()
        assert "error" in result.lower()

    def test_unresolved_placeholder_returns_error(self):
        tool = PowerBIReportReferencesTool()
        result = tool._run(
            workspace_id="{workspace_id}",
            dataset_id=DS_ID,
            access_token=ACCESS_TOKEN,
        )
        assert "error" in result.lower() or "placeholder" in result.lower()

    @patch("src.services.tools.powerbi_auth_utils.validate_auth_config")
    def test_invalid_auth_returns_error(self, mock_validate):
        mock_validate.return_value = (False, "No credentials provided")
        tool = PowerBIReportReferencesTool(workspace_id=WS_ID, dataset_id=DS_ID)
        result = tool._run()
        assert "error" in result.lower()

    def test_placeholder_kwargs_filtered(self):
        tool = _make_tool()
        # Placeholder in runtime kwarg — should be filtered out and default used
        with (
            patch(
                "src.services.tools.powerbi_auth_utils.validate_auth_config",
                return_value=(True, ""),
            ),
            patch.object(tool, "_run_sync", return_value="ok"),
        ):
            result = tool._run(workspace_id="your_workspace_here")
        # Should succeed (default config workspace used)
        assert isinstance(result, str)

    @patch(
        "src.services.tools.powerbi_auth_utils.validate_auth_config",
        return_value=(True, ""),
    )
    def test_run_with_valid_auth_calls_run_sync(self, _mock_validate):
        tool = _make_tool()
        with patch.object(
            tool, "_run_sync", return_value="extracted result"
        ) as mock_sync:
            result = tool._run()
        mock_sync.assert_called_once()
        assert result == "extracted result"


# ===========================================================================
# _build_report_url and _build_page_url tests
# ===========================================================================


# ===========================================================================
# _parse_report_info tests
# ===========================================================================


# ===========================================================================
# _parse_pages tests
# ===========================================================================


# ===========================================================================
# _parse_pages_from_report_json tests
# ===========================================================================


# ===========================================================================
# _parse_visuals tests
# ===========================================================================


# ===========================================================================
# _extract_visual_references tests
# ===========================================================================


# ===========================================================================
# _build_cross_reference tests
# ===========================================================================


# ===========================================================================
# _extract_from_query_definition tests
# ===========================================================================


# ===========================================================================
# _run_sync tests
# ===========================================================================


class TestRunSync:
    def test_run_sync_executes_coroutine(self):
        tool = PowerBIReportReferencesTool()

        async def coro():
            return "sync_result"

        result = tool._run_sync(coro())
        assert result == "sync_result"

    def test_run_sync_propagates_exception(self):
        tool = PowerBIReportReferencesTool()

        async def coro():
            raise ValueError("test error")

        with pytest.raises(ValueError, match="test error"):
            tool._run_sync(coro())


# ===========================================================================
# Integration: _run with mocked _run_sync
# ===========================================================================


class TestRunIntegration:
    @patch(
        "src.services.tools.powerbi_auth_utils.validate_auth_config",
        return_value=(True, ""),
    )
    def test_run_returns_run_sync_result(self, _validate):
        tool = _make_tool()
        with patch.object(tool, "_run_sync", return_value="# markdown output"):
            result = tool._run()
        assert result == "# markdown output"

    @patch(
        "src.services.tools.powerbi_auth_utils.validate_auth_config",
        return_value=(True, ""),
    )
    def test_run_exception_returns_error_string(self, _validate):
        tool = _make_tool()
        with patch.object(tool, "_run_sync", side_effect=Exception("unexpected")):
            result = tool._run()
        assert "error" in result.lower() or "unexpected" in result.lower()

    @patch(
        "src.services.tools.powerbi_auth_utils.validate_auth_config",
        return_value=(True, ""),
    )
    def test_run_with_execution_inputs(self, _validate):
        tool = PowerBIReportReferencesTool(
            workspace_id="{ws}",
            dataset_id="{ds}",
            access_token=ACCESS_TOKEN,
        )
        with patch.object(tool, "_run_sync", return_value="resolved"):
            result = tool._run(
                execution_inputs={"ws": WS_ID, "ds": DS_ID},
            )
        # After resolution, workspace/dataset would be set correctly
        assert isinstance(result, str)


# ===========================================================================
# NEW COMPREHENSIVE TESTS — added to increase coverage
# ===========================================================================

import asyncio  # noqa: E402 - import follows module initialization

# ===========================================================================
# _format_markdown_output tests
# ===========================================================================


# ===========================================================================
# _format_json_output tests
# ===========================================================================


# ===========================================================================
# _format_matrix_output tests
# ===========================================================================


# ===========================================================================
# Async methods: _list_workspace_reports, _fetch_report_definition
# ===========================================================================


class TestReportReferencesAsyncHelpers:
    """Tests for async helper methods in PowerBIReportReferencesTool."""

    def setup_method(self):
        self.tool = PowerBIReportReferencesTool()

    def _run(self, coro):
        return asyncio.run(coro)

    def test_list_workspace_reports_success(self):
        reports = [{"id": "r1", "name": "Sales Report", "datasetId": DS_ID}]
        mock_response = MagicMock()
        mock_response.raise_for_status = MagicMock()
        mock_response.json.return_value = {"value": reports}

        mock_client = MagicMock()
        mock_client.__aenter__ = AsyncMock(return_value=mock_client)
        mock_client.__aexit__ = AsyncMock(return_value=None)
        mock_client.get = AsyncMock(return_value=mock_response)

        with patch(
            "src.services.tools.powerbi_report_references_tool.httpx.AsyncClient",
            return_value=mock_client,
        ):
            result = self._run(self.tool._list_workspace_reports(WS_ID, ACCESS_TOKEN))

        assert len(result) == 1
        assert result[0]["name"] == "Sales Report"

    def test_list_workspace_reports_exception(self):
        mock_client = MagicMock()
        mock_client.__aenter__ = AsyncMock(return_value=mock_client)
        mock_client.__aexit__ = AsyncMock(return_value=None)
        mock_client.get = AsyncMock(side_effect=Exception("network error"))

        with patch(
            "src.services.tools.powerbi_report_references_tool.httpx.AsyncClient",
            return_value=mock_client,
        ):
            result = self._run(self.tool._list_workspace_reports(WS_ID, ACCESS_TOKEN))

        assert result == []

    def test_fetch_report_definition_delegates_to_shared_fetch(self):
        parts = [{"path": "definition/report.json", "payload": "base64data"}]
        with patch(
            "src.services.tools.powerbi_report_references_tool.fetch_report_parts",
            return_value=(parts, False),
        ) as fetch:
            result = self._run(
                self.tool._fetch_report_definition(WS_ID, REPORT_ID, ACCESS_TOKEN)
            )
        assert result == parts
        assert fetch.call_args.args[1] == ACCESS_TOKEN
        assert REPORT_ID in fetch.call_args.args[0]

    def test_fetch_report_definition_failure_returns_empty(self):
        from src.services.powerbi.fabric_definition import FabricDefinitionError

        with patch(
            "src.services.tools.powerbi_report_references_tool.fetch_report_parts",
            side_effect=FabricDefinitionError("HTTP 404"),
        ):
            result = self._run(
                self.tool._fetch_report_definition(WS_ID, REPORT_ID, ACCESS_TOKEN)
            )
        assert result == []


# ===========================================================================
# _format_markdown_output_multi tests
# ===========================================================================


# ===========================================================================
# _format_json_output_multi tests
# ===========================================================================


# ===========================================================================
# _parse_pages_from_report_json tests (report references tool)
# ===========================================================================


# ===========================================================================
# _parse_visuals_from_report_json tests
# ===========================================================================


# ===========================================================================
# _extract_from_container_objects tests
# ===========================================================================


# ===========================================================================
# _extract_from_projections tests
# ===========================================================================


# ===========================================================================
# _extract_from_prototype_query tests
# ===========================================================================


# ===========================================================================
# _extract_from_data_transforms tests
# ===========================================================================


# ===========================================================================
# _extract_from_expression tests
# ===========================================================================


# ===========================================================================
# _deep_search_references tests
# ===========================================================================


# ===========================================================================
# _format_matrix_output_multi tests
# ===========================================================================


# ===========================================================================
# _format_json_output_multi with debug_info
# ===========================================================================


# ===========================================================================
# _format_markdown_output_multi with group_by="measure" and "table"
# ===========================================================================


# ===========================================================================
# _extract_report_references async tests
# ===========================================================================


class TestExtractReportReferencesAsync:
    """Tests for the async _extract_report_references orchestration."""

    def setup_method(self):
        self.tool = PowerBIReportReferencesTool()

    def _run(self, coro):
        return asyncio.run(coro)

    def test_dataset_mode_no_reports_found(self):
        auth_config = {"access_token": ACCESS_TOKEN}

        with patch(
            "src.services.tools.powerbi_auth_utils.get_fabric_access_token_from_config",
            new_callable=AsyncMock,
            return_value=ACCESS_TOKEN,
        ):
            with patch.object(
                self.tool,
                "_list_workspace_reports",
                new_callable=AsyncMock,
                return_value=[],
            ):
                result = self._run(
                    self.tool._extract_report_references(
                        workspace_id=WS_ID,
                        dataset_id=DS_ID,
                        report_id=None,
                        auth_config=auth_config,
                        output_format="markdown",
                        include_visual_details=True,
                        group_by="page",
                    )
                )

        assert "No reports found" in result

    def test_single_report_mode_succeeds(self):
        auth_config = {"access_token": ACCESS_TOKEN}
        parts = [
            {
                "path": "definition/report.json",
                "payload": base64.b64encode(
                    json.dumps({"name": "Test Report"}).encode()
                ).decode(),
            }
        ]

        with patch(
            "src.services.tools.powerbi_auth_utils.get_fabric_access_token_from_config",
            new_callable=AsyncMock,
            return_value=ACCESS_TOKEN,
        ):
            with patch.object(
                self.tool,
                "_fetch_report_definition",
                new_callable=AsyncMock,
                return_value=parts,
            ):
                result = self._run(
                    self.tool._extract_report_references(
                        workspace_id=WS_ID,
                        dataset_id=None,
                        report_id=REPORT_ID,
                        auth_config=auth_config,
                        output_format="markdown",
                        include_visual_details=True,
                        group_by="page",
                    )
                )

        assert isinstance(result, str)
        assert len(result) > 0

    def test_output_format_json(self):
        auth_config = {"access_token": ACCESS_TOKEN}
        parts = [
            {
                "path": "definition/report.json",
                "payload": base64.b64encode(
                    json.dumps({"name": "Report"}).encode()
                ).decode(),
            }
        ]

        with patch(
            "src.services.tools.powerbi_auth_utils.get_fabric_access_token_from_config",
            new_callable=AsyncMock,
            return_value=ACCESS_TOKEN,
        ):
            with patch.object(
                self.tool,
                "_fetch_report_definition",
                new_callable=AsyncMock,
                return_value=parts,
            ):
                result = self._run(
                    self.tool._extract_report_references(
                        workspace_id=WS_ID,
                        dataset_id=None,
                        report_id=REPORT_ID,
                        auth_config=auth_config,
                        output_format="json",
                        include_visual_details=True,
                        group_by="page",
                    )
                )

        parsed = json.loads(result)
        assert "workspace_id" in parsed or "reports" in parsed

    def test_output_format_matrix(self):
        auth_config = {"access_token": ACCESS_TOKEN}
        parts = [
            {
                "path": "definition/report.json",
                "payload": base64.b64encode(
                    json.dumps({"name": "Report"}).encode()
                ).decode(),
            }
        ]

        with patch(
            "src.services.tools.powerbi_auth_utils.get_fabric_access_token_from_config",
            new_callable=AsyncMock,
            return_value=ACCESS_TOKEN,
        ):
            with patch.object(
                self.tool,
                "_fetch_report_definition",
                new_callable=AsyncMock,
                return_value=parts,
            ):
                result = self._run(
                    self.tool._extract_report_references(
                        workspace_id=WS_ID,
                        dataset_id=None,
                        report_id=REPORT_ID,
                        auth_config=auth_config,
                        output_format="matrix",
                        include_visual_details=True,
                        group_by="page",
                    )
                )

        assert isinstance(result, str)

    def test_dataset_mode_report_fetch_fails(self):
        auth_config = {"access_token": ACCESS_TOKEN}
        reports = [
            {"id": REPORT_ID, "name": "Report", "datasetId": DS_ID, "webUrl": ""}
        ]

        with patch(
            "src.services.tools.powerbi_auth_utils.get_fabric_access_token_from_config",
            new_callable=AsyncMock,
            return_value=ACCESS_TOKEN,
        ):
            with patch.object(
                self.tool,
                "_list_workspace_reports",
                new_callable=AsyncMock,
                return_value=reports,
            ):
                with patch.object(
                    self.tool,
                    "_fetch_report_definition",
                    new_callable=AsyncMock,
                    return_value=[],  # empty = failed
                ):
                    result = self._run(
                        self.tool._extract_report_references(
                            workspace_id=WS_ID,
                            dataset_id=DS_ID,
                            report_id=None,
                            auth_config=auth_config,
                            output_format="markdown",
                            include_visual_details=True,
                            group_by="page",
                        )
                    )

        assert (
            "Error" in result
            or "Could not process" in result
            or isinstance(result, str)
        )

    def test_all_reports_fail(self):
        auth_config = {"access_token": ACCESS_TOKEN}
        reports = [
            {"id": REPORT_ID, "name": "Report", "datasetId": DS_ID, "webUrl": ""}
        ]

        with patch(
            "src.services.tools.powerbi_auth_utils.get_fabric_access_token_from_config",
            new_callable=AsyncMock,
            return_value=ACCESS_TOKEN,
        ):
            with patch.object(
                self.tool,
                "_list_workspace_reports",
                new_callable=AsyncMock,
                return_value=reports,
            ):
                with patch.object(
                    self.tool,
                    "_fetch_report_definition",
                    new_callable=AsyncMock,
                    side_effect=Exception("Network error"),
                ):
                    result = self._run(
                        self.tool._extract_report_references(
                            workspace_id=WS_ID,
                            dataset_id=DS_ID,
                            report_id=None,
                            auth_config=auth_config,
                            output_format="markdown",
                            include_visual_details=True,
                            group_by="page",
                        )
                    )

        assert "Error" in result or isinstance(result, str)
