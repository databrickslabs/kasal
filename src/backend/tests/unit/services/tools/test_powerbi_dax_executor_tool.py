"""Unit tests for PowerBIDaxExecutorTool (Tool 82)."""

import json
from unittest.mock import MagicMock, patch

from src.services.tools.powerbi_dax_executor_tool import (
    PowerBIDaxExecutorSchema,
    PowerBIDaxExecutorTool,
)

# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

DAX_QUERY = (
    "EVALUATE SUMMARIZECOLUMNS('Geography'[Region], \"Revenue\", [Total Revenue])"
)
WORKSPACE_ID = "ws-aaaaaaaa-1111-2222-3333-bbbbbbbbbbbb"
DATASET_ID = "ds-cccccccc-4444-5555-6666-dddddddddddd"

PBI_SUCCESS_RESPONSE = {
    "results": [
        {
            "tables": [
                {
                    "rows": [
                        {"[Region]": "North", "[Revenue]": 1234567},
                        {"[Region]": "South", "[Revenue]": 987654},
                    ]
                }
            ]
        }
    ]
}


def _mock_token():
    return "Bearer fake-token-xyz"


def _mock_http_post(status=200, body=None):
    resp = MagicMock()
    resp.status_code = status
    resp.json.return_value = body or PBI_SUCCESS_RESPONSE
    resp.text = json.dumps(body or PBI_SUCCESS_RESPONSE)
    return resp


# ---------------------------------------------------------------------------
# Schema tests
# ---------------------------------------------------------------------------


class TestPowerBIDaxExecutorSchema:
    def test_all_optional_fields(self):
        schema = PowerBIDaxExecutorSchema()
        assert schema.dax_query is None
        assert schema.output_format == "markdown"

    def test_output_format_default(self):
        schema = PowerBIDaxExecutorSchema(dax_query=DAX_QUERY)
        assert schema.output_format == "markdown"

    def test_no_auth_or_plumbing_fields_exposed(self):
        # Connection/auth plumbing is injected via tool_configs at construction
        # time and must never be LLM-fillable schema fields.
        forbidden = {
            "workspace_id",
            "dataset_id",
            "auth_method",
            "tenant_id",
            "client_id",
            "client_secret",
            "username",
            "password",
            "access_token",
        }
        assert not forbidden & set(PowerBIDaxExecutorSchema.model_fields)

    def test_output_format_json(self):
        schema = PowerBIDaxExecutorSchema(output_format="json")
        assert schema.output_format == "json"


# ---------------------------------------------------------------------------
# Initialization tests
# ---------------------------------------------------------------------------


class TestPowerBIDaxExecutorToolInit:
    def test_tool_name(self):
        tool = PowerBIDaxExecutorTool()
        assert tool.name == "Power BI DAX Executor"

    def test_static_config_stored(self):
        tool = PowerBIDaxExecutorTool(
            workspace_id=WORKSPACE_ID,
            dataset_id=DATASET_ID,
            dax_query=DAX_QUERY,
        )
        assert tool._default_config["workspace_id"] == WORKSPACE_ID
        assert tool._default_config["dax_query"] == DAX_QUERY

    def test_empty_init(self):
        tool = PowerBIDaxExecutorTool()
        assert tool._default_config == {}


# ---------------------------------------------------------------------------
# Missing required fields
# ---------------------------------------------------------------------------


class TestMissingFields:
    def test_missing_workspace_id(self):
        tool = PowerBIDaxExecutorTool()
        result = tool._run(
            dataset_id=DATASET_ID, dax_query=DAX_QUERY, access_token="tok"
        )
        assert "error" in result.lower() or "workspace" in result.lower()

    def test_missing_dataset_id(self):
        tool = PowerBIDaxExecutorTool()
        result = tool._run(
            workspace_id=WORKSPACE_ID, dax_query=DAX_QUERY, access_token="tok"
        )
        assert "error" in result.lower() or "dataset" in result.lower()

    def test_missing_dax_query(self):
        tool = PowerBIDaxExecutorTool()
        result = tool._run(
            workspace_id=WORKSPACE_ID, dataset_id=DATASET_ID, access_token="tok"
        )
        assert "error" in result.lower() or "query" in result.lower()

    def test_missing_auth(self):
        tool = PowerBIDaxExecutorTool()
        result = tool._run(
            workspace_id=WORKSPACE_ID,
            dataset_id=DATASET_ID,
            dax_query=DAX_QUERY,
        )
        assert (
            "error" in result.lower()
            or "auth" in result.lower()
            or "token" in result.lower()
        )


# ---------------------------------------------------------------------------
# Successful execution
# ---------------------------------------------------------------------------


class TestSuccessfulExecution:
    @patch(
        "src.services.tools.powerbi_dax_executor_tool.get_powerbi_access_token",
        return_value="fake-token",
    )
    @patch("httpx.AsyncClient.post")
    def test_markdown_output(self, mock_post, mock_token):
        mock_post.return_value = _mock_http_post()
        tool = PowerBIDaxExecutorTool()
        result = tool._run(
            workspace_id=WORKSPACE_ID,
            dataset_id=DATASET_ID,
            dax_query=DAX_QUERY,
            auth_method="user_oauth",
            access_token="tok",
            output_format="markdown",
        )
        assert "North" in result or "Region" in result or "|" in result

    @patch(
        "src.services.tools.powerbi_dax_executor_tool.get_powerbi_access_token",
        return_value="fake-token",
    )
    @patch("httpx.AsyncClient.post")
    def test_json_output(self, mock_post, mock_token):
        mock_post.return_value = _mock_http_post()
        tool = PowerBIDaxExecutorTool()
        result = tool._run(
            workspace_id=WORKSPACE_ID,
            dataset_id=DATASET_ID,
            dax_query=DAX_QUERY,
            auth_method="user_oauth",
            access_token="tok",
            output_format="json",
        )
        # JSON output is a list of row dicts or a dict with result keys
        data = json.loads(result)
        assert isinstance(data, (list, dict))

    @patch(
        "src.services.tools.powerbi_dax_executor_tool.get_powerbi_access_token",
        return_value="fake-token",
    )
    @patch("httpx.AsyncClient.post")
    def test_static_config_used_when_no_kwargs(self, mock_post, mock_token):
        mock_post.return_value = _mock_http_post()
        tool = PowerBIDaxExecutorTool(
            workspace_id=WORKSPACE_ID,
            dataset_id=DATASET_ID,
            dax_query=DAX_QUERY,
            auth_method="user_oauth",
            access_token="tok",
        )
        result = tool._run()
        assert "error" not in result.lower() or "North" in result or "|" in result


# ---------------------------------------------------------------------------
# API error handling
# ---------------------------------------------------------------------------


class TestApiErrorHandling:
    @patch(
        "src.services.tools.powerbi_dax_executor_tool.get_powerbi_access_token",
        return_value="fake-token",
    )
    @patch("httpx.AsyncClient.post")
    def test_api_401_returns_error(self, mock_post, mock_token):
        mock_post.return_value = _mock_http_post(
            status=401, body={"error": {"code": "Unauthorized"}}
        )
        tool = PowerBIDaxExecutorTool()
        result = tool._run(
            workspace_id=WORKSPACE_ID,
            dataset_id=DATASET_ID,
            dax_query=DAX_QUERY,
            auth_method="user_oauth",
            access_token="bad-tok",
        )
        assert (
            "error" in result.lower()
            or "401" in result
            or "unauthorized" in result.lower()
        )

    @patch(
        "src.services.tools.powerbi_dax_executor_tool.get_powerbi_access_token",
        side_effect=Exception("Token acquisition failed"),
    )
    def test_auth_failure_returns_error(self, mock_token):
        tool = PowerBIDaxExecutorTool()
        result = tool._run(
            workspace_id=WORKSPACE_ID,
            dataset_id=DATASET_ID,
            dax_query=DAX_QUERY,
            auth_method="service_principal",
            tenant_id="t",
            client_id="c",
            client_secret="s",
        )
        assert "error" in result.lower()

    @patch(
        "src.services.tools.powerbi_dax_executor_tool.get_powerbi_access_token",
        return_value="fake-token",
    )
    @patch("httpx.AsyncClient.post", side_effect=Exception("Connection timeout"))
    def test_network_error_returns_error(self, mock_post, mock_token):
        tool = PowerBIDaxExecutorTool()
        result = tool._run(
            workspace_id=WORKSPACE_ID,
            dataset_id=DATASET_ID,
            dax_query=DAX_QUERY,
            auth_method="user_oauth",
            access_token="tok",
        )
        result_lower = result.lower()
        assert (
            "error" in result_lower
            or "failed" in result_lower
            or "timeout" in result_lower
        )


# ---------------------------------------------------------------------------
# Output format tests
# ---------------------------------------------------------------------------


class TestOutputFormats:
    @patch(
        "src.services.tools.powerbi_dax_executor_tool.get_powerbi_access_token",
        return_value="fake-token",
    )
    @patch("httpx.AsyncClient.post")
    def test_empty_result_set(self, mock_post, mock_token):
        mock_post.return_value = _mock_http_post(
            body={"results": [{"tables": [{"rows": []}]}]}
        )
        tool = PowerBIDaxExecutorTool()
        result = tool._run(
            workspace_id=WORKSPACE_ID,
            dataset_id=DATASET_ID,
            dax_query=DAX_QUERY,
            auth_method="user_oauth",
            access_token="tok",
        )
        assert result is not None
        assert len(result) > 0


class TestDaxExecutorThrottling:
    """executeQueries HTTP 429 is waited out and retried (shared policy in powerbi/http_retry)."""

    def test_throttled_execute_queries_is_retried(self):
        import asyncio
        from unittest.mock import AsyncMock, MagicMock, patch

        from src.services.tools.powerbi_dax_executor_tool import PowerBIDaxExecutorTool

        throttled = MagicMock(status_code=429, headers={"Retry-After": "2"}, text="")
        ok = MagicMock(status_code=200, headers={}, text="")
        ok.raise_for_status = MagicMock()
        ok.json.return_value = {"results": [{"tables": [{"rows": [{"Amount": 1}]}]}]}

        from types import SimpleNamespace

        from src.services.powerbi import http_retry

        # Only the retry module's sleep: a global asyncio.sleep patch also catches
        # unrelated awaits on a busy worker, which made assert_awaited_once flaky.
        sleep = AsyncMock()
        with (
            patch(
                "httpx.AsyncClient.post", new=AsyncMock(side_effect=[throttled, ok])
            ) as post,
            patch.object(http_retry, "asyncio", SimpleNamespace(sleep=sleep)),
        ):
            tool = PowerBIDaxExecutorTool()
            result = asyncio.run(
                tool._execute_dax_query("ws", "ds", "tok", "EVALUATE {1}")
            )

        assert result["success"] is True
        assert post.await_count == 2
        sleep.assert_awaited_once_with(3.0)


class TestDaxExecutorTableFormatting:
    """Column headers come back as [T].[C], T[C] or [name]; nulls are empty cells."""

    def test_headers_are_cleaned_and_nulls_are_empty(self):
        from src.services.tools.powerbi_dax_executor_tool import PowerBIDaxExecutorTool

        cols = [
            "[tgt]",
            "C_Dim_Geography[business_unit]",
            "[Sales].[Amount]",
            "'Dim X'[y]",
        ]
        rows = [dict(zip(cols, [None, "BU1", 3, "a"]))]
        out = PowerBIDaxExecutorTool()._format_output(rows, cols, "markdown")
        header, _sep, row = out.splitlines()
        assert header == "| tgt | business_unit | Amount | y |"
        assert row == "|  | BU1 | 3 | a |"
