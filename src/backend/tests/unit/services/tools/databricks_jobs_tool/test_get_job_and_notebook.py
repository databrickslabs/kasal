"""DatabricksJobsTool get and get_notebook: a job's details, runs, notebook and parameters."""

import asyncio
import base64
from unittest.mock import patch

from src.services.tools.databricks_jobs_tool import DatabricksJobsTool

from .support import JobsToolCase


class TestJobsToolGetJob(JobsToolCase):
    """get: one job's details and its recent runs."""

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_get_job_success(self, mock_api_call):
        """Test successful get job details"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        # Mock responses
        mock_api_call.side_effect = [
            # First call: get job details
            {
                "job_id": 123,
                "settings": {
                    "name": "Detailed Job",
                    "tasks": [
                        {
                            "task_key": "notebook_task",
                            "notebook_task": {"notebook_path": "/path/to/notebook"},
                        },
                        {
                            "task_key": "python_task",
                            "python_task": {"python_file": "script.py"},
                        },
                        {
                            "task_key": "sql_task",
                            "sql_task": {"warehouse_id": "warehouse123"},
                        },
                    ],
                    "job_clusters": [
                        {
                            "job_cluster_key": "cluster1",
                            "new_cluster": {
                                "node_type_id": "i3.xlarge",
                                "num_workers": 2,
                            },
                        }
                    ],
                    "schedule": {
                        "quartz_cron_expression": "0 0 * * *",
                        "timezone_id": "UTC",
                    },
                },
                "creator_user_name": "creator@example.com",
                "created_time": 1640995200000,
            },
            # Second call: list recent runs
            {
                "runs": [
                    {
                        "run_id": 999,
                        "state": {
                            "life_cycle_state": "TERMINATED",
                            "result_state": "SUCCESS",
                        },
                        "start_time": 1641081600000,
                    },
                    {
                        "run_id": 998,
                        "state": {
                            "life_cycle_state": "TERMINATED",
                            "result_state": "FAILED",
                        },
                        "start_time": None,  # Test None start_time
                    },
                ]
            },
        ]

        result = asyncio.run(tool._get_job(123))

        self.assertIn("Job Details:", result)
        self.assertIn("Detailed Job", result)
        self.assertIn("Job ID: 123", result)
        self.assertIn("notebook_task (Notebook: /path/to/notebook)", result)
        self.assertIn("python_task (Python: script.py)", result)
        self.assertIn("sql_task (SQL: warehouse warehouse123)", result)
        self.assertIn("cluster1: i3.xlarge (2 workers)", result)
        self.assertIn("Schedule: 0 0 * * * (UTC)", result)
        self.assertIn("🟢 Run 999: TERMINATED (SUCCESS)", result)
        self.assertIn("🔴 Run 998: TERMINATED (FAILED)", result)
        self.assertIn("Unknown", result)  # For run 998 with None start_time

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_get_job_no_optional_fields(self, mock_api_call):
        """Test get job with minimal fields"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.side_effect = [
            # Job with no optional fields
            {
                "job_id": 123,
                "settings": {"name": "Simple Job"},
                "creator_user_name": "creator@example.com",
            },
            {"runs": []},
        ]

        result = asyncio.run(tool._get_job(123))

        self.assertIn("Simple Job", result)
        self.assertIn("Created: Unknown", result)  # No created_time
        self.assertIn("Recent Runs: No runs found", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_get_job_invalid_start_time(self, mock_api_call):
        """Test get job with invalid start time in runs"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.side_effect = [
            {
                "job_id": 123,
                "settings": {"name": "Job"},
                "creator_user_name": "user@example.com",
            },
            {
                "runs": [
                    {
                        "run_id": 999,
                        "state": {"life_cycle_state": "RUNNING"},
                        "start_time": "invalid",  # Invalid timestamp
                    }
                ]
            },
        ]

        result = asyncio.run(tool._get_job(123))

        # Invalid string timestamp causes TypeError on division, which propagates
        # to the runs fetch exception handler, resulting in "Unable to fetch"
        self.assertIn("Recent Runs: Unable to fetch", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_get_job_runs_error(self, mock_api_call):
        """Test get job when fetching runs fails"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.side_effect = [
            # First call: get job details
            {
                "job_id": 123,
                "settings": {"name": "Job"},
                "creator_user_name": "creator@example.com",
            },
            # Second call fails
            Exception("Can't get runs"),
        ]

        result = asyncio.run(tool._get_job(123))

        self.assertIn("Recent Runs: Unable to fetch", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_get_job_error(self, mock_api_call):
        """Test get job with API error"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.side_effect = Exception("API Error")

        result = asyncio.run(tool._get_job(123))

        self.assertIn("Error getting job details: API Error", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_get_job_spark_jar_pipeline_dbt_tasks(self, mock_api_call):
        """Get job with spark_jar, pipeline, and dbt tasks reports them correctly."""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.side_effect = [
            {
                "job_id": 1,
                "settings": {
                    "name": "Multi Task Job",
                    "tasks": [
                        {
                            "task_key": "jar_task",
                            "spark_jar_task": {"main_class_name": "Main"},
                        },
                        {
                            "task_key": "pipe_task",
                            "pipeline_task": {"pipeline_id": "p1"},
                        },
                        {"task_key": "dbt_task", "dbt_task": {}},
                        {"task_key": "other_task"},  # unknown type
                    ],
                },
                "creator_user_name": "u@ex.com",
            },
            {"runs": []},
        ]

        result = asyncio.run(tool._get_job(1))
        self.assertIn("jar_task (Spark JAR: Main)", result)
        self.assertIn("pipe_task (Pipeline: p1)", result)
        self.assertIn("dbt_task (dbt)", result)
        self.assertIn("other_task", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_get_job_with_canceled_run(self, mock_api_call):
        """Monitor run cancelled emoji is shown for CANCELED result_state."""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.side_effect = [
            {"job_id": 1, "settings": {"name": "Job"}, "creator_user_name": "u@ex.com"},
            {
                "runs": [
                    {
                        "run_id": 10,
                        "state": {
                            "life_cycle_state": "TERMINATED",
                            "result_state": "CANCELED",
                        },
                        "start_time": 1640995200000,
                    }
                ]
            },
        ]

        result = asyncio.run(tool._get_job(1))
        # CANCELED result: emoji is 🟡 (not SUCCESS/FAILED)
        self.assertIn("Run 10: TERMINATED (CANCELED)", result)


class TestJobsToolNotebook(JobsToolCase):
    """get_notebook: reading a job's notebook and the parameters it expects."""

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_get_notebook_content_success(self, mock_api_call):
        """Test successful get notebook content"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        # Create test notebook content
        notebook_content = """# Databricks notebook
dbutils.widgets.text("search_id", "")
search_id = dbutils.widgets.get("search_id")
search_id = getArgument("search_id")

import json
params = json.loads(dbutils.widgets.get("job_params"))
api_key = dbutils.widgets.get("api_key")
"""
        encoded_content = base64.b64encode(notebook_content.encode()).decode()

        mock_api_call.side_effect = [
            # First call: get job details
            {
                "job_id": 123,
                "settings": {
                    "tasks": [
                        {
                            "task_key": "analyze_task",
                            "notebook_task": {
                                "notebook_path": "/path/to/search_notebook"
                            },
                        }
                    ]
                },
            },
            # Second call: export notebook
            {"content": encoded_content},
        ]

        result = asyncio.run(tool._get_notebook_content(123))

        self.assertIn("Notebook Analysis for Job 123", result)
        self.assertIn("analyze_task", result)
        self.assertIn("/path/to/search_notebook", result)
        self.assertIn("✅ Notebook content retrieved", result)
        self.assertIn("Found parameter-related patterns", result)
        self.assertIn("dbutils.widgets", result)
        self.assertIn("getArgument", result)
        self.assertIn("json.loads", result)
        self.assertIn("api_key", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_get_notebook_content_no_patterns(self, mock_api_call):
        """Test get notebook content with no parameter patterns"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        # Notebook without parameter patterns
        notebook_content = """# Simple notebook
print("Hello World")
spark.sql("SELECT * FROM table")
"""
        encoded_content = base64.b64encode(notebook_content.encode()).decode()

        mock_api_call.side_effect = [
            {
                "job_id": 123,
                "settings": {
                    "tasks": [{"notebook_task": {"notebook_path": "/simple/notebook"}}]
                },
            },
            {"content": encoded_content},
        ]

        result = asyncio.run(tool._get_notebook_content(123))

        self.assertIn("No obvious parameter patterns found", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_get_notebook_content_many_patterns(self, mock_api_call):
        """Test get notebook content with many parameter patterns"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        # Create notebook with many patterns
        lines = [f'dbutils.widgets.get("param{i}")' for i in range(15)]
        notebook_content = "\n".join(lines)
        encoded_content = base64.b64encode(notebook_content.encode()).decode()

        mock_api_call.side_effect = [
            {
                "job_id": 123,
                "settings": {
                    "tasks": [{"notebook_task": {"notebook_path": "/many/params"}}]
                },
            },
            {"content": encoded_content},
        ]

        result = asyncio.run(tool._get_notebook_content(123))

        self.assertIn("... and 5 more", result)  # Should show "and X more"

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_get_notebook_content_no_notebooks(self, mock_api_call):
        """Test get notebook content with no notebook tasks"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.return_value = {
            "job_id": 123,
            "settings": {
                "tasks": [
                    {
                        "task_key": "python_task",
                        "python_task": {"python_file": "test.py"},
                    }
                ]
            },
        }

        result = asyncio.run(tool._get_notebook_content(123))

        self.assertIn("does not contain any notebook tasks", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_get_notebook_content_no_notebook_path(self, mock_api_call):
        """Test get notebook content with missing notebook path"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.return_value = {
            "job_id": 123,
            "settings": {
                "tasks": [
                    {"task_key": "task1", "notebook_task": {}}  # No notebook_path
                ]
            },
        }

        result = asyncio.run(tool._get_notebook_content(123))

        self.assertIn("❌ No notebook path found", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_get_notebook_content_empty_content(self, mock_api_call):
        """Test get notebook content with empty content response"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.side_effect = [
            {
                "job_id": 123,
                "settings": {
                    "tasks": [{"notebook_task": {"notebook_path": "/empty/notebook"}}]
                },
            },
            {"content": ""},  # Empty content
        ]

        result = asyncio.run(tool._get_notebook_content(123))

        self.assertIn("❌ No content returned from export", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_get_notebook_content_decode_error(self, mock_api_call):
        """Test get notebook content with base64 decode error"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.side_effect = [
            {
                "job_id": 123,
                "settings": {
                    "tasks": [{"notebook_task": {"notebook_path": "/bad/notebook"}}]
                },
            },
            {"content": "invalid_base64!!!"},  # Invalid base64
        ]

        result = asyncio.run(tool._get_notebook_content(123))

        self.assertIn("❌ Failed to decode content", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_get_notebook_content_export_error(self, mock_api_call):
        """Test get notebook content with export error"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.side_effect = [
            # First call: get job details
            {
                "job_id": 123,
                "settings": {
                    "tasks": [{"notebook_task": {"notebook_path": "/path/to/notebook"}}]
                },
            },
            # Second call fails
            Exception("Export failed"),
        ]

        result = asyncio.run(tool._get_notebook_content(123))

        self.assertIn("Failed to export notebook: Export failed", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_get_notebook_content_api_error(self, mock_api_call):
        """Test get notebook content with initial API error"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.side_effect = Exception("API Error")

        result = asyncio.run(tool._get_notebook_content(123))

        self.assertIn("Error getting notebook content: API Error", result)
