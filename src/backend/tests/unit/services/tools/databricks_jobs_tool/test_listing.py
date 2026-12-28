"""DatabricksJobsTool list and list_my_jobs, and how a job list is formatted."""

import asyncio
from unittest.mock import patch

from src.services.tools.databricks_jobs_tool import DatabricksJobsTool

from .support import JobsToolCase


class TestJobsToolListing(JobsToolCase):
    """list and list_my_jobs, and how a job list is formatted."""

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_list_jobs_success(self, mock_api_call):
        """Test successful list jobs"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.return_value = {
            "jobs": [
                {
                    "job_id": 123,
                    "settings": {
                        "name": "Test Job 1",
                        "tasks": [{"notebook_task": {"notebook_path": "/test1"}}],
                        "schedule": {"quartz_cron_expression": "0 0 * * *"},
                    },
                    "creator_user_name": "user1@example.com",
                    "created_time": 1640995200000,
                },
                {
                    "job_id": 456,
                    "settings": {
                        "name": "Test Job 2",
                        "tasks": [
                            {"python_task": {"python_file": "test.py"}},
                            {"sql_task": {"warehouse_id": "warehouse123"}},
                        ],
                    },
                    "creator_user_name": "user2@example.com",
                    "created_time": 1641081600000,
                },
            ]
        }

        result = asyncio.run(tool._list_jobs(limit=10))

        self.assertIn("Found 2 jobs", result)
        self.assertIn("Test Job 1", result)
        self.assertIn("Test Job 2", result)
        self.assertIn("ID: 123", result)
        self.assertIn("ID: 456", result)
        self.assertIn("Schedule: 0 0 * * *", result)
        # Check for task types in either order since set() doesn't guarantee order
        self.assertTrue(
            "2 task(s) (Python, SQL)" in result or "2 task(s) (SQL, Python)" in result,
            f"Expected task types not found in result: {result}",
        )

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_list_jobs_with_unknown_task_type(self, mock_api_call):
        """Test list jobs with unknown task type"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.return_value = {
            "jobs": [
                {
                    "job_id": 123,
                    "settings": {
                        "name": "Job with Unknown Task",
                        "tasks": [{"unknown_task": {"some_field": "value"}}],
                    },
                    "creator_user_name": "user@example.com",
                    "created_time": None,  # Test None created_time
                }
            ]
        }

        result = asyncio.run(tool._list_jobs(limit=10))

        self.assertIn("1 task(s) (Other)", result)
        self.assertIn("Created: Unknown", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_list_jobs_with_filter(self, mock_api_call):
        """Test list jobs with name filter"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.return_value = {
            "jobs": [
                {
                    "job_id": 123,
                    "settings": {"name": "Production Job"},
                    "creator_user_name": "user@example.com",
                    "created_time": 1640995200000,
                },
                {
                    "job_id": 456,
                    "settings": {"name": "Test Job"},
                    "creator_user_name": "user@example.com",
                    "created_time": 1640995200000,
                },
            ]
        }

        result = asyncio.run(tool._list_jobs(limit=10, name_filter="production"))

        self.assertIn("Found 1 jobs", result)
        self.assertIn("Production Job", result)
        self.assertNotIn("Test Job", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_list_jobs_filter_by_id(self, mock_api_call):
        """Test list jobs filtering by job ID"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.return_value = {
            "jobs": [
                {
                    "job_id": 123,
                    "settings": {"name": "Job 123"},
                    "creator_user_name": "user@example.com",
                },
                {
                    "job_id": 456,
                    "settings": {"name": "Job 456"},
                    "creator_user_name": "user@example.com",
                },
            ]
        }

        result = asyncio.run(tool._list_jobs(limit=10, name_filter="123"))

        self.assertIn("Found 1 jobs", result)
        self.assertIn("Job 123", result)
        self.assertNotIn("Job 456", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_list_jobs_empty(self, mock_api_call):
        """Test list jobs with no results"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.return_value = {"jobs": []}

        result = asyncio.run(tool._list_jobs(limit=10))

        self.assertEqual(result, "No jobs found in workspace.")

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_list_jobs_no_jobs_key(self, mock_api_call):
        """Test list jobs when response has no 'jobs' key"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.return_value = {}

        result = asyncio.run(tool._list_jobs(limit=10))

        self.assertEqual(result, "No jobs found in workspace.")

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_list_jobs_invalid_created_time(self, mock_api_call):
        """Test list jobs with invalid created_time"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.return_value = {
            "jobs": [
                {
                    "job_id": 123,
                    "settings": {"name": "Job"},
                    "creator_user_name": "user@example.com",
                    "created_time": "invalid",  # Invalid timestamp
                }
            ]
        }

        result = asyncio.run(tool._list_jobs(limit=10))

        # Invalid string timestamp causes TypeError on division (str / int),
        # which is not caught by the (ValueError, OSError, OverflowError) handler
        # in format_job_list, so it propagates to the outer exception handler
        self.assertIn("Error listing jobs:", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_list_jobs_error(self, mock_api_call):
        """Test list jobs with API error"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.side_effect = Exception("API Error")

        result = asyncio.run(tool._list_jobs(limit=10))

        self.assertIn("Error listing jobs: API Error", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_list_my_jobs_success(self, mock_api_call):
        """Test successful list my jobs"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        # Mock responses
        mock_api_call.side_effect = [
            # First call: get current user
            {"userName": "current.user@example.com"},
            # Second call: list all jobs
            {
                "jobs": [
                    {
                        "job_id": 123,
                        "settings": {"name": "My Job", "tasks": []},
                        "creator_user_name": "current.user@example.com",
                        "created_time": 1640995200000,
                    },
                    {
                        "job_id": 456,
                        "settings": {"name": "Other User Job", "tasks": []},
                        "creator_user_name": "other.user@example.com",
                        "created_time": 1640995200000,
                    },
                ]
            },
        ]

        result = asyncio.run(tool._list_my_jobs(limit=10))

        self.assertIn("Found 1 jobs created by current.user@example.com", result)
        self.assertIn("My Job", result)
        self.assertNotIn("Other User Job", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_list_my_jobs_with_emails(self, mock_api_call):
        """Test list my jobs when user info has emails instead of userName"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        # Mock responses
        mock_api_call.side_effect = [
            # First call: get current user with emails
            {"emails": [{"value": "current.user@example.com"}]},
            # Second call: list all jobs
            {
                "jobs": [
                    {
                        "job_id": 123,
                        "settings": {"name": "My Job"},
                        "creator_user_name": "current.user@example.com",
                    }
                ]
            },
        ]

        result = asyncio.run(tool._list_my_jobs(limit=10))

        self.assertIn("Found 1 jobs created by current.user@example.com", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_list_my_jobs_no_current_user(self, mock_api_call):
        """Test list my jobs when can't determine current user"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        # Mock responses
        mock_api_call.side_effect = [
            # First call fails
            Exception("Can't get user"),
            # Second call: list all jobs
            {
                "jobs": [
                    {
                        "job_id": 123,
                        "settings": {"name": "Job 1"},
                        "creator_user_name": "user1@example.com",
                        "created_time": 1640995200000,
                    }
                ]
            },
        ]

        result = asyncio.run(tool._list_my_jobs(limit=10))

        self.assertIn("Found 1 jobs:", result)
        self.assertIn("Job 1", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_list_my_jobs_with_filter(self, mock_api_call):
        """Test list my jobs with name filter"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.side_effect = [
            {"userName": "user@example.com"},
            {
                "jobs": [
                    {
                        "job_id": 123,
                        "settings": {"name": "My Production Job"},
                        "creator_user_name": "user@example.com",
                    },
                    {
                        "job_id": 456,
                        "settings": {"name": "My Test Job"},
                        "creator_user_name": "user@example.com",
                    },
                ]
            },
        ]

        result = asyncio.run(tool._list_my_jobs(limit=10, name_filter="production"))

        self.assertIn("Found 1 jobs", result)
        self.assertIn("My Production Job", result)
        self.assertNotIn("My Test Job", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_list_my_jobs_no_jobs(self, mock_api_call):
        """Test list my jobs with no jobs"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.side_effect = [{"userName": "user@example.com"}, {"jobs": []}]

        result = asyncio.run(tool._list_my_jobs(limit=10))

        self.assertIn("No jobs found created by user@example.com", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_list_my_jobs_error(self, mock_api_call):
        """Test list my jobs with API error"""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        mock_api_call.side_effect = Exception("API Error")

        result = asyncio.run(tool._list_my_jobs(limit=10))

        self.assertIn("Error listing my jobs: API Error", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_list_jobs_pagination(self, mock_api_call):
        """List jobs follows pagination tokens until has_more=False."""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        page1_jobs = [
            {
                "job_id": i,
                "settings": {"name": f"Job {i}", "tasks": []},
                "creator_user_name": "user@example.com",
            }
            for i in range(1, 4)
        ]
        page2_jobs = [
            {
                "job_id": i,
                "settings": {"name": f"Job {i}", "tasks": []},
                "creator_user_name": "user@example.com",
            }
            for i in range(4, 6)
        ]

        mock_api_call.side_effect = [
            {"jobs": page1_jobs, "has_more": True, "next_page_token": "tok1"},
            {"jobs": page2_jobs, "has_more": False},
        ]

        result = asyncio.run(tool._list_jobs(limit=100))
        self.assertIn("Found 5 jobs", result)

    @patch("src.services.tools.databricks_jobs_tool.DatabricksJobsTool._make_api_call")
    def test_list_my_jobs_pagination(self, mock_api_call):
        """list_my_jobs follows pagination."""
        tool = DatabricksJobsTool(tool_config=self.tool_config)

        page1_jobs = [
            {
                "job_id": i,
                "settings": {"name": f"Job {i}", "tasks": []},
                "creator_user_name": "user@example.com",
            }
            for i in range(1, 4)
        ]
        page2_jobs = [
            {
                "job_id": i,
                "settings": {"name": f"Job {i}", "tasks": []},
                "creator_user_name": "user@example.com",
            }
            for i in range(4, 6)
        ]

        mock_api_call.side_effect = [
            {"userName": "user@example.com"},
            {"jobs": page1_jobs, "has_more": True, "next_page_token": "tok1"},
            {"jobs": page2_jobs, "has_more": False},
        ]

        result = asyncio.run(tool._list_my_jobs(limit=100))
        self.assertIn("Found 5 jobs created by user@example.com", result)
