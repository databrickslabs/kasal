"""DatabricksJobsToolSchema, and the permanent block on create/submit (no code execution)."""

import unittest

from pydantic import ValidationError

from src.services.tools.databricks_jobs_tool import (
    VALID_ACTIONS,
    DatabricksJobsTool,
    DatabricksJobsToolSchema,
)


class TestDatabricksJobsToolSchema(unittest.TestCase):
    """Unit tests for DatabricksJobsToolSchema with 100% coverage"""

    def test_valid_list_action(self):
        """Test creating a valid schema for list action"""
        schema = DatabricksJobsToolSchema(action="list", limit=10)

        self.assertEqual(schema.action, "list")
        self.assertEqual(schema.limit, 10)
        self.assertIsNone(schema.job_id)
        self.assertIsNone(schema.run_id)

    def test_valid_list_my_jobs_action(self):
        """Test creating a valid schema for list_my_jobs action"""
        schema = DatabricksJobsToolSchema(
            action="list_my_jobs", limit=15, name_filter="test"
        )

        self.assertEqual(schema.action, "list_my_jobs")
        self.assertEqual(schema.limit, 15)
        self.assertEqual(schema.name_filter, "test")

    def test_valid_get_action(self):
        """Test creating a valid schema for get action"""
        schema = DatabricksJobsToolSchema(action="get", job_id=123)

        self.assertEqual(schema.action, "get")
        self.assertEqual(schema.job_id, 123)

    def test_valid_get_notebook_action(self):
        """Test creating a valid schema for get_notebook action"""
        schema = DatabricksJobsToolSchema(action="get_notebook", job_id=456)

        self.assertEqual(schema.action, "get_notebook")
        self.assertEqual(schema.job_id, 456)

    def test_valid_run_action(self):
        """Test creating a valid schema for run action"""
        schema = DatabricksJobsToolSchema(
            action="run", job_id=789, job_params={"key": "value"}
        )

        self.assertEqual(schema.action, "run")
        self.assertEqual(schema.job_id, 789)
        self.assertEqual(schema.job_params, {"key": "value"})

    def test_valid_monitor_action(self):
        """Test creating a valid schema for monitor action"""
        schema = DatabricksJobsToolSchema(action="monitor", run_id=999)

        self.assertEqual(schema.action, "monitor")
        self.assertEqual(schema.run_id, 999)

    def test_create_action_rejected(self):
        """SECURITY: 'create' (arbitrary code execution) is no longer a valid action."""
        job_config = {
            "name": "Test Job",
            "tasks": [
                {"task_key": "task1", "notebook_task": {"notebook_path": "/test"}}
            ],
        }
        with self.assertRaises(ValueError) as cm:
            DatabricksJobsToolSchema(action="create", job_config=job_config)
        self.assertIn("Invalid action", str(cm.exception))

    def test_case_insensitive_action(self):
        """Test that action validation is case insensitive"""
        # Test uppercase
        schema = DatabricksJobsToolSchema(action="LIST", limit=5)
        self.assertEqual(schema.action, "LIST")

        # Test mixed case
        schema = DatabricksJobsToolSchema(action="LiSt_My_JoBs")
        self.assertEqual(schema.action, "LiSt_My_JoBs")

    def test_invalid_action(self):
        """Test schema validation with invalid action"""
        with self.assertRaises(ValueError) as cm:
            DatabricksJobsToolSchema(action="invalid")

        self.assertIn("Invalid action 'invalid'", str(cm.exception))

    def test_get_action_missing_job_id(self):
        """Test schema validation for get action without job_id"""
        with self.assertRaises(ValueError) as cm:
            DatabricksJobsToolSchema(action="get")

        self.assertIn("job_id is required for action 'get'", str(cm.exception))

    def test_get_notebook_action_missing_job_id(self):
        """Test get_notebook action without job_id"""
        with self.assertRaises(ValueError) as cm:
            DatabricksJobsToolSchema(action="get_notebook")

        self.assertIn("job_id is required for action 'get_notebook'", str(cm.exception))

    def test_run_action_missing_job_id(self):
        """Test schema validation for run action without job_id"""
        with self.assertRaises(ValueError) as cm:
            DatabricksJobsToolSchema(action="run")

        self.assertIn("job_id is required for action 'run'", str(cm.exception))

    def test_monitor_action_missing_run_id(self):
        """Test schema validation for monitor action without run_id"""
        with self.assertRaises(ValueError) as cm:
            DatabricksJobsToolSchema(action="monitor")

        self.assertIn("run_id is required for action 'monitor'", str(cm.exception))

    def test_create_action_missing_job_config(self):
        """'create' is rejected as an invalid action (code execution disabled)."""
        with self.assertRaises(ValueError) as cm:
            DatabricksJobsToolSchema(action="create")

        self.assertIn("Invalid action", str(cm.exception))

    def test_schema_default_limit(self):
        """Test schema uses default limit when not specified"""
        schema = DatabricksJobsToolSchema(action="list")
        self.assertEqual(schema.limit, 20)

    def test_job_params_validation_dict(self):
        """Test job_params validation with dict"""
        schema = DatabricksJobsToolSchema(
            action="run", job_id=123, job_params={"param1": "value1", "param2": 123}
        )
        self.assertEqual(schema.job_params, {"param1": "value1", "param2": 123})

    def test_job_params_validation_list(self):
        """Test job_params validation with list"""
        schema = DatabricksJobsToolSchema(
            action="run",
            job_id=123,
            job_params=["--arg1", "value1", "--arg2", "value2"],
        )
        self.assertEqual(schema.job_params, ["--arg1", "value1", "--arg2", "value2"])

    def test_job_params_validation_invalid_type(self):
        """Test job_params validation with invalid type"""
        with self.assertRaises(ValueError) as cm:
            DatabricksJobsToolSchema(
                action="run", job_id=123, job_params="invalid_string"
            )
        # Pydantic v2 gives a different error message
        self.assertIn("validation error", str(cm.exception).lower())

    def test_job_params_validation_none(self):
        """Test job_params validation with None (should pass)"""
        schema = DatabricksJobsToolSchema(action="run", job_id=123, job_params=None)
        self.assertIsNone(schema.job_params)

    def test_job_params_validation_empty_dict(self):
        """Test job_params validation with empty dict"""
        schema = DatabricksJobsToolSchema(action="run", job_id=123, job_params={})
        self.assertEqual(schema.job_params, {})

    def test_job_params_validation_empty_list(self):
        """Test job_params validation with empty list"""
        schema = DatabricksJobsToolSchema(action="run", job_id=123, job_params=[])
        self.assertEqual(schema.job_params, [])

    def test_name_filter_with_list(self):
        """Test name_filter parameter with list action"""
        schema = DatabricksJobsToolSchema(action="list", name_filter="search_term")
        self.assertEqual(schema.name_filter, "search_term")

    def test_name_filter_with_list_my_jobs(self):
        """Test name_filter parameter with list_my_jobs action"""
        schema = DatabricksJobsToolSchema(action="list_my_jobs", name_filter="my_job")
        self.assertEqual(schema.name_filter, "my_job")

    def test_all_optional_fields_none(self):
        """Test schema with all optional fields as None"""
        schema = DatabricksJobsToolSchema(
            action="list",
            job_id=None,
            run_id=None,
            limit=None,
            name_filter=None,
            job_params=None,
        )
        self.assertEqual(schema.action, "list")
        self.assertIsNone(schema.job_id)
        self.assertIsNone(schema.run_id)
        self.assertIsNone(schema.limit)  # Explicitly set to None
        self.assertIsNone(schema.name_filter)
        self.assertIsNone(schema.job_params)


class TestCodeExecutionDisabled(unittest.TestCase):
    """P1 (H11): 'create'/'submit' (arbitrary code execution) are permanently
    disabled — not in VALID_ACTIONS and hard-blocked in _run (no opt-in)."""

    BASE_CFG = {
        "DATABRICKS_API_KEY": "dapiTEST",
        "DATABRICKS_HOST": "https://x.cloud.databricks.com",
        "group_id": "g1",
    }

    def _tool(self, **extra):
        cfg = dict(self.BASE_CFG)
        cfg.update(extra)
        return DatabricksJobsTool(tool_config=cfg)

    def test_create_and_submit_not_in_valid_actions(self):
        self.assertNotIn("create", VALID_ACTIONS)
        self.assertNotIn("submit", VALID_ACTIONS)

    def test_schema_rejects_create(self):
        with self.assertRaises(ValidationError):
            DatabricksJobsToolSchema(action="create", job_config={"name": "x"})

    def test_schema_rejects_submit(self):
        with self.assertRaises(ValidationError):
            DatabricksJobsToolSchema(action="submit", tasks=[{"notebook_task": {}}])

    def test_run_hard_blocks_create(self):
        # Defense-in-depth: even calling _run directly (bypassing the schema)
        # must refuse, with no config able to re-enable it.
        tool = self._tool()
        result = tool._run(action="create", job_config={"name": "x"})
        self.assertIn("not supported", result.lower())

    def test_run_hard_blocks_submit(self):
        tool = self._tool()
        result = tool._run(
            action="submit", tasks=[{"notebook_task": {"notebook_path": "/x"}}]
        )
        self.assertIn("not supported", result.lower())

    def test_read_action_not_blocked(self):
        # 'run' (trigger an existing job by id) is not a code-execution action.
        tool = self._tool()
        result = tool._run(action="run", job_id=123)
        self.assertNotIn("not supported", result.lower())
