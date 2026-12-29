"""DatabricksJobsTool construction, credentials and auth headers, and how _run dispatches an action."""

import asyncio
from unittest.mock import AsyncMock, patch

from src.services.tools.databricks_jobs_tool import (
    DatabricksJobsTool,
    DatabricksJobsToolSchema,
)

from .support import JobsToolCase


class TestJobsToolSetup(JobsToolCase):
    """Construction, host and credential handling, auth headers and the tool's metadata."""

    def test_tool_initialization_with_config(self):
        """Test DatabricksJobsTool initialization with config"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        self.assertEqual(tool._host, "test-workspace.cloud.databricks.com")
        self.assertEqual(tool._token, "test-api-key")
        # Test single execution control attributes
        self.assertIsNone(tool.max_usage_count)
        self.assertEqual(tool.current_usage_count, 0)

    def test_tool_initialization_empty_config(self):
        """Test initialization with empty config"""
        tool = DatabricksJobsTool(tool_config={})
        self.assertIsNotNone(tool)

    def test_tool_initialization_none_config(self):
        """Test initialization with None config"""
        tool = DatabricksJobsTool(tool_config=None)
        self.assertIsNotNone(tool)

    def test_tool_initialization_with_parameter(self):
        """Test initialization with databricks_host parameter"""
        tool = DatabricksJobsTool(
            databricks_host="param-workspace.cloud.databricks.com",
            tool_config={"DATABRICKS_API_KEY": "test-key"},
        )

        self.assertEqual(tool._host, "param-workspace.cloud.databricks.com")
        self.assertEqual(tool._token, "test-key")

    def test_tool_initialization_lowercase_host_key(self):
        """Test initialization with lowercase databricks_host in config"""
        tool = DatabricksJobsTool(
            tool_config={
                "databricks_host": "lowercase-host.databricks.com",
                "DATABRICKS_API_KEY": "test-key",
            }
        )

        self.assertEqual(tool._host, "lowercase-host.databricks.com")

    def test_tool_initialization_token_key(self):
        """Test initialization with 'token' key in config"""
        tool = DatabricksJobsTool(
            tool_config={
                "DATABRICKS_HOST": "test.databricks.com",
                "token": "test-token-key",
            }
        )

        self.assertEqual(tool._token, "test-token-key")

    def test_initialization_with_pat_config(self):
        """Test initialization with PAT token in config"""
        tool_config = {
            "DATABRICKS_HOST": "test-workspace.cloud.databricks.com",
            "DATABRICKS_API_KEY": "test-pat-token",
        }

        tool = DatabricksJobsTool(tool_config=tool_config)

        self.assertEqual(tool._host, "test-workspace.cloud.databricks.com")
        self.assertEqual(tool._token, "test-pat-token")

    def test_host_processing(self):
        """URL, http and list forms normalise to a bare host; empty falls back."""
        key = {"DATABRICKS_API_KEY": "test-key"}
        host = "test-workspace.cloud.databricks.com"
        cases = [
            ({"databricks_host": f"https://{host}/"}, host),
            ({"databricks_host": f"http://{host}"}, host),
            ({"tool_config": {"DATABRICKS_HOST": [host, "w2.x.com"], **key}}, host),
            (
                {"tool_config": {"DATABRICKS_HOST": [], **key}},
                "your-workspace.cloud.databricks.com",
            ),
        ]
        for kwargs, expected in cases:
            with self.subTest(kwargs=kwargs):
                self.assertEqual(DatabricksJobsTool(**kwargs)._host, expected)

    def test_environment_variable_fallback(self):
        """Test authentication via tool_config"""
        # Provide authentication via tool_config (simulating how the tool is actually used)
        tool_config = {
            "DATABRICKS_HOST": "env-workspace.cloud.databricks.com",
            "DATABRICKS_API_KEY": "env-api-key",
        }

        tool = DatabricksJobsTool(tool_config=tool_config)

        self.assertEqual(tool._host, "env-workspace.cloud.databricks.com")
        self.assertEqual(tool._token, "env-api-key")

    def test_environment_variable_databricks_token(self):
        """Test authentication via tool_config with DATABRICKS_TOKEN"""
        # Provide authentication via tool_config (simulating how the tool is actually used)
        tool_config = {
            "DATABRICKS_HOST": "env-workspace.cloud.databricks.com",
            "token": "env-token",  # Using 'token' key as per the tool's __init__ logic
        }

        tool = DatabricksJobsTool(tool_config=tool_config)

        self.assertEqual(tool._host, "env-workspace.cloud.databricks.com")
        self.assertEqual(tool._token, "env-token")

    def test_authentication_validation_no_auth(self):
        """Test authentication validation with no auth"""
        tool = DatabricksJobsTool(token_required=True)
        tool._token = None

        result = tool._run(action="list")

        self.assertIn("no authentication available", result)

    def test_authentication_validation_with_token_required_false(self):
        """Test with token_required=False"""
        tool = DatabricksJobsTool(token_required=False)
        # Should not show warning
        self.assertIsNotNone(tool)

    @patch("src.services.tools.databricks_jobs_utils.client.aiohttp.ClientSession")
    def test_get_auth_headers_with_pat(self, mock_session):
        """Test _get_auth_headers with PAT token"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        # Run async method
        loop = asyncio.new_event_loop()
        headers = loop.run_until_complete(tool._get_auth_headers())
        loop.close()

        self.assertEqual(headers["Authorization"], "Bearer test-api-key")
        self.assertEqual(headers["Content-Type"], "application/json")

    @patch(
        "src.services.settings.api_keys.ApiKeysService.get_provider_api_key",
        new_callable=AsyncMock,
    )
    def test_get_auth_headers_without_group_never_looks_up_keys(self, mock_get_api_key):
        """No group_id: refused before any (unscoped) API-key lookup."""
        tool = DatabricksJobsTool()
        tool._token = None
        tool._group_id = None
        loop = asyncio.new_event_loop()
        with self.assertRaises(Exception) as cm:
            loop.run_until_complete(tool._get_auth_headers())
        loop.close()
        self.assertIn("group_id is required", str(cm.exception))
        mock_get_api_key.assert_not_called()

    @patch("src.services.tools.databricks_jobs_utils.client.aiohttp.ClientSession")
    @patch(
        "src.services.settings.api_keys.ApiKeysService.get_provider_api_key",
        new_callable=AsyncMock,
    )
    def test_get_auth_headers_no_token_error(self, mock_get_api_key, mock_session):
        """Test _get_auth_headers with no token raises error"""
        tool = DatabricksJobsTool()
        tool._token = None
        tool._group_id = "group-1"  # a lookup needs a group; None is refused earlier

        # Mock the API Keys Service to return None (no API key found)
        mock_get_api_key.return_value = None

        # Run async method and expect exception
        loop = asyncio.new_event_loop()
        with self.assertRaises(Exception) as cm:
            loop.run_until_complete(tool._get_auth_headers())
        loop.close()

        self.assertIn("No authentication token available", str(cm.exception))

    def test_tool_description_and_name(self):
        """Test tool has proper name and description"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        self.assertEqual(tool.name, "Databricks Jobs Manager")
        self.assertIn("REST API 2.2", tool.description)
        self.assertIn("list all jobs", tool.description)
        self.assertIn("get_notebook", tool.description)
        self.assertIn("IMPORTANT:", tool.description)

    def test_args_schema(self):
        """Test tool has correct args schema"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        self.assertEqual(tool.args_schema, DatabricksJobsToolSchema)

    def test_all_initialization_paths(self):
        """Test all possible initialization paths"""
        # Test with PAT in config
        tool = DatabricksJobsTool(tool_config={"DATABRICKS_API_KEY": "pat-token"})
        self.assertEqual(tool._token, "pat-token")

        # Test with parameter taking precedence over config
        tool = DatabricksJobsTool(
            databricks_host="param-host.com",
            tool_config={"DATABRICKS_HOST": "config-host.com"},
        )
        self.assertEqual(tool._host, "param-host.com")

    def test_edge_cases(self):
        """Test various edge cases"""
        # Test with None as various parameters
        tool = DatabricksJobsTool(
            databricks_host=None,
            tool_config=None,
            token_required=False,
            user_token=None,
        )
        self.assertIsNotNone(tool)

        # Test with empty strings
        tool = DatabricksJobsTool(
            databricks_host="", tool_config={"DATABRICKS_API_KEY": ""}
        )
        self.assertIsNotNone(tool)


class TestJobsToolDispatch(JobsToolCase):
    """_run: action validation, dispatch, timing, and the hard block on create/submit."""

    def test_invalid_action_error(self):
        """Test handling of invalid actions"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        result = tool._run(action="invalid_action")
        self.assertIn("Invalid action 'invalid_action'", result)

    def test_run_with_validation_error(self):
        """Test _run with validation error"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        # Missing required job_id for get action
        result = tool._run(action="get")
        self.assertIn("job_id is required", result)

    def test_run_with_exception_in_action(self):
        """Test _run with exception during action execution"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        with patch.object(tool, "_list_jobs", side_effect=Exception("Test error")):
            result = tool._run(action="list")
            self.assertIn("Error executing Databricks Jobs action", result)
            self.assertIn("Test error", result)

    def test_run_with_unknown_action_after_validation(self):
        """Test _run with action that fails validation"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        result = tool._run(action="fake_action")
        self.assertIn("Error executing Databricks Jobs action", result)
        self.assertIn("Invalid action 'fake_action'", result)

    def test_run_with_timing_over_2_seconds(self):
        """Test that timing info is added when execution takes > 2 seconds"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        # Mock a slow operation
        async def slow_list(*args, **kwargs):
            return "Results"

        with patch.object(
            tool, "_list_jobs", new_callable=AsyncMock, return_value="Results"
        ):
            # Patch time.time in the tool module: first call returns 0 (start),
            # all subsequent calls return 2.5 (simulates >2s elapsed).
            _calls = [0]

            def _mock_time():
                val = _calls[0]
                _calls[0] = 2.5
                return val

            with patch(
                "src.services.tools.databricks_jobs_tool.time.time",
                side_effect=_mock_time,
            ):
                result = tool._run(action="list")
                self.assertIn("⏱️ Performance: Action took", result)
                self.assertIn("Results", result)

    def test_run_all_actions(self):
        """Test _run with all valid actions"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        # Mock all async methods
        async def mock_async_method(*args, **kwargs):
            return "Mocked result"

        with patch.object(tool, "_list_jobs", side_effect=mock_async_method):
            result = tool._run(action="list")
            self.assertIn("Mocked result", result)

        with patch.object(tool, "_list_my_jobs", side_effect=mock_async_method):
            result = tool._run(action="list_my_jobs")
            self.assertIn("Mocked result", result)

        with patch.object(tool, "_get_job", side_effect=mock_async_method):
            result = tool._run(action="get", job_id=123)
            self.assertIn("Mocked result", result)

        with patch.object(tool, "_get_notebook_content", side_effect=mock_async_method):
            result = tool._run(action="get_notebook", job_id=123)
            self.assertIn("Mocked result", result)

        with patch.object(tool, "_run_job", side_effect=mock_async_method):
            result = tool._run(action="run", job_id=123)
            self.assertIn("Mocked result", result)

        with patch.object(tool, "_monitor_run", side_effect=mock_async_method):
            result = tool._run(action="monitor", run_id=456)
            self.assertIn("Mocked result", result)

        # SECURITY: 'create' is rejected before anything is dispatched.
        with patch.object(
            tool, "_run_job", side_effect=mock_async_method
        ) as dispatched:
            result = tool._run(action="create", job_config={"name": "test"})
            self.assertIn("not supported", result.lower())
            dispatched.assert_not_called()

    def test_create_action_is_hard_blocked(self):
        """SECURITY: 'create' is rejected in _run before any API call is made."""
        DatabricksJobsTool.clear_execution_tracking()
        tool = DatabricksJobsTool(tool_config=self.tool_config)
        job_config = {"name": "Test Job", "tasks": [{"task_key": "task1"}]}
        with (
            patch.object(tool, "_make_api_call") as api_call,
            patch(
                "src.services.tools.databricks_jobs_tool._run_async_in_sync_context"
            ) as dispatch,
        ):
            result = tool._run(action="create", job_config=job_config)
        self.assertIn("not supported", result.lower())
        api_call.assert_not_called()
        dispatch.assert_not_called()

    def test_run_async_in_sync_context_no_running_loop(self):
        """Executes normally when no event loop is running."""
        from src.services.tools.databricks_jobs_tool import (
            _run_async_in_sync_context,
        )

        async def coro():
            return "result"

        result = _run_async_in_sync_context(coro())
        self.assertEqual(result, "result")

    def test_schema_get_output_requires_run_id(self):
        """get_output action raises ValueError when run_id is None."""
        with self.assertRaises(ValueError):
            DatabricksJobsToolSchema(action="get_output")

    def test_run_submit_action_is_hard_blocked(self):
        """SECURITY: 'submit' (arbitrary code execution) is rejected in _run."""
        tool = DatabricksJobsTool(tool_config=self.tool_config)
        tasks = [{"task_key": "t1", "notebook_task": {"notebook_path": "/p"}}]

        with patch(
            "src.services.tools.databricks_jobs_tool._run_async_in_sync_context"
        ) as dispatch:
            result = tool._run(action="submit", tasks=tasks)
            self.assertIn("not supported", result.lower())
            dispatch.assert_not_called()

    def test_run_get_output_action(self):
        """_run with get_output action dispatches to _get_run_output."""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        with patch.object(
            tool, "_get_run_output", return_value="output"
        ) as mock_output:
            result = tool._run(action="get_output", run_id=42)
            self.assertIn("output", result)
            mock_output.assert_called_once_with(42)
