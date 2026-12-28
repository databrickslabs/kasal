"""DatabricksJobsTool run, monitor and get_output for an existing job's runs."""

import asyncio
from unittest.mock import patch

from src.services.tools.databricks_jobs_tool import DatabricksJobsTool

from .support import JobsToolCase


class TestJobsToolRunAndMonitor(JobsToolCase):
    """run, monitor and get_output for an existing job's runs."""

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_run_job_success(self, mock_api_call):
        """Test successful job run"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.side_effect = [
            # First call: run job
            {"run_id": 456},
            # Second call: get run status
            {"state": {"life_cycle_state": "PENDING", "result_state": ""}},
        ]

        result = asyncio.run(tool._run_job(123, {"param1": "value1"}))

        self.assertIn("✅ Successfully triggered job 123", result)
        self.assertIn("Run ID: 456", result)
        self.assertIn("Status: PENDING", result)
        self.assertIn("Parameters passed:", result)
        self.assertIn('"param1": "value1"', result)
        self.assertIn("Monitor progress with: action='monitor', run_id=456", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_run_job_without_params(self, mock_api_call):
        """Test run job without parameters"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.side_effect = [
            {"run_id": 456},
            {"state": {"life_cycle_state": "RUNNING"}},
        ]

        result = asyncio.run(tool._run_job(123))

        self.assertIn("✅ Successfully triggered job 123", result)
        self.assertNotIn("Parameters passed:", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_run_job_no_run_id(self, mock_api_call):
        """Test run job with no run_id in response"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.return_value = {}

        result = asyncio.run(tool._run_job(123))

        self.assertIn("Error: No run_id returned", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_run_job_status_check_fails(self, mock_api_call):
        """Test run job when status check fails"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.side_effect = [
            # First call: run job
            {"run_id": 456},
            # Second call fails
            Exception("Can't get status"),
        ]

        result = asyncio.run(tool._run_job(123))

        self.assertIn("✅ Successfully triggered job 123", result)
        self.assertIn("Run ID: 456", result)
        self.assertIn("Status: Unable to check initial status", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_run_job_error(self, mock_api_call):
        """Test run job with API error"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.side_effect = Exception("API Error")

        result = asyncio.run(tool._run_job(123))

        self.assertIn("Error triggering job run: API Error", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_monitor_run_success(self, mock_api_call):
        """Test successful run monitoring"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.return_value = {
            "run_id": 456,
            "job_id": 123,
            "state": {
                "life_cycle_state": "TERMINATED",
                "result_state": "SUCCESS",
                "state_message": "Run completed successfully",
            },
            "start_time": 1641081600000,
            "end_time": 1641081900000,
            "tasks": [
                {
                    "task_key": "task1",
                    "state": {
                        "life_cycle_state": "TERMINATED",
                        "result_state": "SUCCESS",
                    },
                }
            ],
        }

        result = asyncio.run(tool._monitor_run(456))

        self.assertIn("Run Status for 456", result)
        self.assertIn("✅ Job ID: 123", result)
        self.assertIn("Status: TERMINATED (SUCCESS)", result)
        self.assertIn("Message: Run completed successfully", result)
        self.assertIn("Duration: 300.0s", result)
        self.assertIn("✅ task1: TERMINATED (SUCCESS)", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_monitor_run_running(self, mock_api_call):
        """Test monitoring running job"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.return_value = {
            "run_id": 456,
            "job_id": 123,
            "state": {"life_cycle_state": "RUNNING", "result_state": ""},
            "start_time": 1641081600000,
        }

        result = asyncio.run(tool._monitor_run(456))

        self.assertIn("🔄 Job ID: 123", result)
        self.assertIn("Status: RUNNING", result)
        self.assertIn("Ended: Running", result)
        self.assertIn("Duration: In progress", result)
        self.assertIn("Job is still running", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_monitor_run_pending(self, mock_api_call):
        """Test monitoring pending job"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.return_value = {
            "run_id": 456,
            "job_id": 123,
            "state": {"life_cycle_state": "PENDING", "result_state": ""},
        }

        result = asyncio.run(tool._monitor_run(456))

        self.assertIn("🔄 Job ID: 123", result)
        self.assertIn("Status: PENDING", result)
        self.assertIn("Started: Not started", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_monitor_run_failed(self, mock_api_call):
        """Test monitoring failed job"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.return_value = {
            "run_id": 456,
            "job_id": 123,
            "state": {
                "life_cycle_state": "TERMINATED",
                "result_state": "FAILED",
                "state_message": "Task failed with error",
            },
            "start_time": 1641081600000,
            "end_time": 1641081700000,
        }

        result = asyncio.run(tool._monitor_run(456))

        self.assertIn("❌ Job ID: 123", result)
        self.assertIn("Status: TERMINATED (FAILED)", result)
        self.assertIn("Message: Task failed with error", result)
        self.assertIn(
            "Job failed. Get output with: action='get_output', run_id=456", result
        )
        self.assertIn("Check logs in Databricks UI for job 123, run 456", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_monitor_run_unknown_state(self, mock_api_call):
        """Test monitoring with unknown state"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.return_value = {
            "run_id": 456,
            "job_id": 123,
            "state": {"life_cycle_state": "UNKNOWN", "result_state": ""},
        }

        result = asyncio.run(tool._monitor_run(456))

        self.assertIn("🟡 Job ID: 123", result)  # Default emoji
        self.assertIn("Status: UNKNOWN", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_monitor_run_invalid_timestamps(self, mock_api_call):
        """Test monitor run with invalid timestamps"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.return_value = {
            "run_id": 456,
            "job_id": 123,
            "state": {"life_cycle_state": "TERMINATED"},
            "start_time": "invalid",
            "end_time": "invalid",
        }

        result = asyncio.run(tool._monitor_run(456))

        # Invalid string timestamps cause TypeError on division (str / int),
        # which is not caught by the (ValueError, OSError, OverflowError) handler,
        # so it propagates to the outer exception handler
        self.assertIn("Error monitoring run:", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_monitor_run_with_failed_task(self, mock_api_call):
        """Test monitor run with failed tasks"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.return_value = {
            "run_id": 456,
            "job_id": 123,
            "state": {"life_cycle_state": "TERMINATED", "result_state": "FAILED"},
            "tasks": [
                {
                    "task_key": "task1",
                    "state": {
                        "life_cycle_state": "TERMINATED",
                        "result_state": "FAILED",
                    },
                },
                {
                    "task_key": "task2",
                    "state": {"life_cycle_state": "RUNNING", "result_state": ""},
                },
            ],
        }

        result = asyncio.run(tool._monitor_run(456))

        self.assertIn("❌ task1: TERMINATED (FAILED)", result)
        self.assertIn("🔄 task2: RUNNING", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_monitor_run_error(self, mock_api_call):
        """Test monitor run with API error"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.side_effect = Exception("API Error")

        result = asyncio.run(tool._monitor_run(456))

        self.assertIn("Error monitoring run: API Error", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_monitor_run_canceled(self, mock_api_call):
        """Canceled run shows 🚫 emoji."""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.return_value = {
            "run_id": 456,
            "job_id": 123,
            "state": {
                "life_cycle_state": "TERMINATED",
                "result_state": "CANCELED",
                "state_message": "",
            },
            "start_time": 1641081600000,
            "end_time": 1641081700000,
        }

        result = asyncio.run(tool._monitor_run(456))
        self.assertIn("🚫 Job ID: 123", result)
        self.assertIn("CANCELED", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_monitor_run_task_canceled(self, mock_api_call):
        """Task with CANCELED result gets 🚫 emoji."""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.return_value = {
            "run_id": 456,
            "job_id": 123,
            "state": {"life_cycle_state": "TERMINATED", "result_state": "CANCELED"},
            "tasks": [
                {
                    "task_key": "t1",
                    "state": {
                        "life_cycle_state": "TERMINATED",
                        "result_state": "CANCELED",
                    },
                }
            ],
        }

        result = asyncio.run(tool._monitor_run(456))
        self.assertIn("🚫 t1: TERMINATED (CANCELED)", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_run_job_with_list_params(self, mock_api_call):
        """run_job with list params uses python_params key."""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.side_effect = [
            {"run_id": 789},
            {"state": {"life_cycle_state": "RUNNING"}},
        ]

        result = asyncio.run(tool._run_job(1, ["--arg1", "val1"]))
        self.assertIn("Successfully triggered job 1", result)
        # python_params path
        call_payload = mock_api_call.call_args_list[0][0][2]  # third positional arg
        self.assertIn("python_params", call_payload)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_run_job_with_result_state(self, mock_api_call):
        """run_job shows result_state in output if returned."""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.side_effect = [
            {"run_id": 100},
            {
                "state": {
                    "life_cycle_state": "TERMINATED",
                    "result_state": "SUCCESS",
                }
            },
        ]

        result = asyncio.run(tool._run_job(1, {"key": "val"}))
        self.assertIn("TERMINATED (SUCCESS)", result)
        self.assertIn("Parameters passed:", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_run_job_status_check_fails_with_params(self, mock_api_call):
        """run_job status-check-failed path still shows params."""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.side_effect = [
            {"run_id": 100},
            Exception("status check failed"),
        ]

        result = asyncio.run(tool._run_job(1, {"key": "val"}))
        self.assertIn("Parameters passed:", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_get_run_output_notebook_output(self, mock_api_call):
        """get_run_output shows notebook result and truncation warning."""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.return_value = {
            "notebook_output": {"result": "my result", "truncated": True}
        }

        result = asyncio.run(tool._get_run_output(1))
        self.assertIn("Notebook Output:", result)
        self.assertIn("my result", result)
        self.assertIn("truncated", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_get_run_output_notebook_empty_result(self, mock_api_call):
        """get_run_output shows (empty) when notebook result is empty string."""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.return_value = {
            "notebook_output": {"result": "", "truncated": False}
        }

        result = asyncio.run(tool._get_run_output(1))
        self.assertIn("(empty)", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_get_run_output_error_and_trace(self, mock_api_call):
        """get_run_output shows error and truncated trace."""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        long_trace = "Traceback " + "x" * 2100
        mock_api_call.return_value = {
            "error": "Something went wrong",
            "error_trace": long_trace,
        }

        result = asyncio.run(tool._get_run_output(1))
        self.assertIn("Error: Something went wrong", result)
        self.assertIn("Error Trace:", result)
        self.assertIn("truncated", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_get_run_output_sql_output(self, mock_api_call):
        """get_run_output shows SQL output sections."""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.return_value = {
            "sql_output": {
                "query_output": {
                    "query_text": "SELECT 1",
                    "warehouse_id": "wh-123",
                    "output_link": "https://example.com",
                },
                "dashboard_output": {"widgets": [{"id": "w1"}]},
                "alert_output": {"alert_state": "TRIGGERED"},
            }
        }

        result = asyncio.run(tool._get_run_output(1))
        self.assertIn("SQL Output:", result)
        self.assertIn("SELECT 1", result)
        self.assertIn("wh-123", result)
        self.assertIn("https://example.com", result)
        self.assertIn("Dashboard Widgets: 1", result)
        self.assertIn("Alert State: TRIGGERED", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_get_run_output_run_job_output(self, mock_api_call):
        """get_run_output shows run_job_output section."""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.return_value = {"run_job_output": {"run_id": 999}}

        result = asyncio.run(tool._get_run_output(1))
        self.assertIn("Run Job Output:", result)
        self.assertIn("Triggered Run ID: 999", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_get_run_output_metadata(self, mock_api_call):
        """get_run_output shows metadata run state."""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.return_value = {
            "notebook_output": {"result": "ok"},
            "metadata": {
                "state": {
                    "life_cycle_state": "TERMINATED",
                    "result_state": "SUCCESS",
                    "state_message": "All done",
                }
            },
        }

        result = asyncio.run(tool._get_run_output(1))
        self.assertIn("Run State: TERMINATED (SUCCESS)", result)
        self.assertIn("Message: All done", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_get_run_output_no_output(self, mock_api_call):
        """get_run_output shows 'No output data available' when empty."""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.return_value = {}

        result = asyncio.run(tool._get_run_output(1))
        self.assertIn("No output data available", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_get_run_output_error(self, mock_api_call):
        """get_run_output handles API exception."""
        tool = DatabricksJobsTool(tool_config=self.tool_config)
        mock_api_call.side_effect = Exception("API Error")

        result = asyncio.run(tool._get_run_output(1))
        self.assertIn("Error getting run output: API Error", result)
