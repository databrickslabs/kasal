"""DatabricksJobsTool single-execution and per-action limits."""

from unittest.mock import patch

from src.services.tools.databricks_jobs_tool import DatabricksJobsTool

from .support import JobsToolCase


class TestJobsToolExecutionLimits(JobsToolCase):
    """Single-execution and per-action limits."""

    # Single Execution Control Tests
    def test_single_execution_run_duplicate_prevention(self):
        """Test that duplicate run actions are prevented"""
        # Clear global tracking before test
        DatabricksJobsTool.clear_execution_tracking()

        tool = DatabricksJobsTool(tool_config=self.tool_config)

        # First run should succeed
        with patch.object(
            tool,
            "_run_job",
            return_value="✅ Successfully triggered job 123\nRun ID: 456\nStatus: RUNNING",
        ):
            result1 = tool._run(action="run", job_id=123, job_params={"test": "value"})
            self.assertIn("Successfully triggered job 123", result1)
            self.assertIn("📊 Action Usage: run 1/1", result1)

        # Verify global tracking
        stats = DatabricksJobsTool.get_execution_stats()
        self.assertEqual(stats["tracked_runs"], 1)

        # Second identical run should be prevented by action limit
        result2 = tool._run(action="run", job_id=123, job_params={"test": "value"})
        self.assertIn("⚠️ ACTION LIMIT REACHED", result2)
        self.assertIn("usage limit of 1", result2)

    def test_single_execution_run_different_params_blocked(self):
        """Test that different params for same job are blocked after first run"""
        # Clear global tracking before test
        DatabricksJobsTool.clear_execution_tracking()

        tool = DatabricksJobsTool(tool_config=self.tool_config)

        # First run with params
        with patch.object(
            tool,
            "_run_job",
            return_value="✅ Successfully triggered job 123\nRun ID: 456\nStatus: RUNNING",
        ):
            result1 = tool._run(action="run", job_id=123, job_params={"test": "value1"})
            self.assertIn("Successfully triggered job 123", result1)

        # Second run with different params should hit usage limit
        result2 = tool._run(action="run", job_id=123, job_params={"test": "value2"})
        self.assertIn("⚠️ ACTION LIMIT REACHED", result2)
        self.assertIn("usage limit of 1", result2)

    def test_single_execution_other_actions_unlimited(self):
        """Test that other actions (list, get, monitor) are not limited"""
        # Clear global tracking before test
        DatabricksJobsTool.clear_execution_tracking()

        tool = DatabricksJobsTool(tool_config=self.tool_config)

        # Simulate using up the single execution limit with a run
        with patch.object(
            tool,
            "_run_job",
            return_value="✅ Successfully triggered job 123\nRun ID: 456",
        ):
            tool._run(action="run", job_id=123)

        # Other actions should still work
        with patch.object(tool, "_list_jobs", return_value="Jobs listed"):
            result = tool._run(action="list")
            self.assertIn("Jobs listed", result)

        with patch.object(tool, "_get_job", return_value="Job details"):
            result = tool._run(action="get", job_id=123)
            self.assertIn("Job details", result)

        with patch.object(tool, "_monitor_run", return_value="Run status"):
            result = tool._run(action="monitor", run_id=456)
            self.assertIn("Run status", result)

    def test_single_execution_across_multiple_instances(self):
        """Test that duplicate runs are prevented across multiple tool instances"""
        # Clear global tracking before test
        DatabricksJobsTool.clear_execution_tracking()

        # Create first tool instance
        tool1 = DatabricksJobsTool(tool_config=self.tool_config)

        # First run with tool1 should succeed
        with patch.object(
            tool1,
            "_run_job",
            return_value="✅ Successfully triggered job 123\nRun ID: 456\nStatus: RUNNING",
        ):
            result1 = tool1._run(action="run", job_id=123, job_params={"test": "value"})
            self.assertIn("Successfully triggered job 123", result1)

        # Create second tool instance (simulating what happens in workflow)
        tool2 = DatabricksJobsTool(tool_config=self.tool_config)

        # Second run with tool2 should be prevented due to global tracking
        result2 = tool2._run(action="run", job_id=123, job_params={"test": "value"})
        self.assertIn("⚠️ DUPLICATE RUN PREVENTED", result2)
        self.assertIn("Previous run_id: 456", result2)
        self.assertIn("Global tracking stats: 1 runs", result2)

        # Verify global tracking persists across instances
        stats = DatabricksJobsTool.get_execution_stats()
        self.assertEqual(stats["tracked_runs"], 1)

    def test_single_execution_run_without_params(self):
        """Test single execution control with run action without parameters"""
        # Clear global tracking before test
        DatabricksJobsTool.clear_execution_tracking()

        tool = DatabricksJobsTool(tool_config=self.tool_config)

        # First run without params
        with patch.object(
            tool,
            "_run_job",
            return_value="✅ Successfully triggered job 123\nRun ID: 456",
        ):
            result1 = tool._run(action="run", job_id=123)
            self.assertIn("Successfully triggered job 123", result1)

        # Second run without params should be prevented
        result2 = tool._run(action="run", job_id=123)
        self.assertIn("⚠️ ACTION LIMIT REACHED", result2)

    def test_single_execution_failed_run_not_tracked(self):
        """Test that failed runs are not tracked for duplicate prevention"""
        # Clear global tracking before test
        DatabricksJobsTool.clear_execution_tracking()

        tool = DatabricksJobsTool(tool_config=self.tool_config)

        # First run fails
        with patch.object(tool, "_run_job", return_value="Error: Job failed to start"):
            result1 = tool._run(action="run", job_id=123, job_params={"test": "value"})
            self.assertIn("Error: Job failed to start", result1)
            self.assertNotIn("📊 Usage Count", result1)

        # Verify nothing was tracked globally
        stats = DatabricksJobsTool.get_execution_stats()
        self.assertEqual(stats["tracked_runs"], 0)

        # Second run with same params should be allowed (since first failed)
        with patch.object(
            tool,
            "_run_job",
            return_value="✅ Successfully triggered job 123\nRun ID: 456",
        ):
            result2 = tool._run(action="run", job_id=123, job_params={"test": "value"})
            self.assertIn("Successfully triggered job 123", result2)

    def test_deterministic_hash_consistency(self):
        """Test that the deterministic hash produces consistent results"""
        # Same data should produce same hash
        data1 = {"search_id": "abc", "params": {"query": "test", "city": "zurich"}}
        data2 = {
            "params": {"city": "zurich", "query": "test"},
            "search_id": "abc",
        }  # Different order

        hash1 = DatabricksJobsTool._deterministic_hash(data1)
        hash2 = DatabricksJobsTool._deterministic_hash(data2)

        self.assertEqual(hash1, hash2)  # Should be equal despite different ordering
        self.assertEqual(len(hash1), 16)  # Hash should be 16 characters

        # Different data should produce different hash
        data3 = {"search_id": "xyz", "params": {"query": "test", "city": "zurich"}}
        hash3 = DatabricksJobsTool._deterministic_hash(data3)

        self.assertNotEqual(hash1, hash3)

        # Test with nested structures
        complex_data1 = {
            "job_params": {
                "search_params": {"city": "zurich", "query": "gym"},
                "api_key": "test-key",
                "unique_identifier": "test-uuid",
            }
        }
        complex_data2 = {
            "job_params": {
                "unique_identifier": "test-uuid",
                "search_params": {"query": "gym", "city": "zurich"},  # Different order
                "api_key": "test-key",
            }
        }

        complex_hash1 = DatabricksJobsTool._deterministic_hash(complex_data1)
        complex_hash2 = DatabricksJobsTool._deterministic_hash(complex_data2)

        self.assertEqual(
            complex_hash1, complex_hash2
        )  # Should be equal despite different ordering

    def test_per_action_limits_initialization(self):
        """Test per-action limits initialization"""
        # Test with default limits
        tool1 = DatabricksJobsTool(tool_config=self.tool_config)
        self.assertEqual(tool1._action_limits["run"], 1)
        self.assertIsNone(tool1._action_limits["list"])
        self.assertIsNone(tool1._action_limits["get"])

        # Test with custom limits
        custom_limits = {"run": 3, "list": 10, "get": None}
        tool2 = DatabricksJobsTool(
            tool_config=self.tool_config, action_limits=custom_limits
        )
        self.assertEqual(tool2._action_limits["run"], 3)
        self.assertEqual(tool2._action_limits["list"], 10)
        self.assertIsNone(tool2._action_limits["get"])

    def test_per_action_limits_enforcement(self):
        """Test that per-action limits are properly enforced"""
        # Clear global tracking before test
        DatabricksJobsTool.clear_execution_tracking()

        # Create tool with custom limits
        tool = DatabricksJobsTool(
            tool_config=self.tool_config,
            action_limits={
                "run": 2,  # Allow 2 runs
                "get": 3,  # Allow 3 gets
                "list": None,  # Unlimited lists
            },
        )

        # Test run action (limit of 2)
        with patch.object(
            tool,
            "_run_job",
            return_value="✅ Successfully triggered job 123\nRun ID: 456",
        ):
            # First run should work
            result1 = tool._run(action="run", job_id=123)
            self.assertIn("Successfully triggered job", result1)
            self.assertIn("Action Usage: run 1/2", result1)

            # Second run should work
            result2 = tool._run(action="run", job_id=124)
            self.assertIn("Successfully triggered job", result2)
            self.assertIn("Action Usage: run 2/2", result2)

            # Third run should be blocked
            result3 = tool._run(action="run", job_id=125)
            self.assertIn("⚠️ ACTION LIMIT REACHED", result3)
            self.assertIn("'run' action has reached its usage limit of 2", result3)

        # Test get action (limit of 3)
        with patch.object(tool, "_get_job", return_value="Job details"):
            for i in range(3):
                result = tool._run(action="get", job_id=100 + i)
                self.assertIn("Job details", result)
                self.assertEqual(tool._action_usage_counts["get"], i + 1)

            # Fourth get should be blocked
            result = tool._run(action="get", job_id=104)
            self.assertIn("⚠️ ACTION LIMIT REACHED", result)
            self.assertIn("'get' action has reached its usage limit of 3", result)

        # Test list action (unlimited)
        with patch.object(tool, "_list_jobs", return_value="Jobs listed"):
            for i in range(10):  # Should all work
                result = tool._run(action="list")
                self.assertIn("Jobs listed", result)
                self.assertEqual(tool._action_usage_counts["list"], i + 1)

    def test_per_action_limits_with_failures(self):
        """Test that only successful run actions count against limits"""
        # Clear global tracking before test
        DatabricksJobsTool.clear_execution_tracking()

        tool = DatabricksJobsTool(
            tool_config=self.tool_config, action_limits={"run": 2}  # Allow 2 runs
        )

        # Failed run doesn't count against limit (for run actions)
        with patch.object(
            tool, "_run_job", return_value="Error: Failed to trigger job"
        ):
            result1 = tool._run(action="run", job_id=123)
            self.assertIn("Error", result1)
            self.assertEqual(
                tool._action_usage_counts["run"], 0
            )  # Not incremented for failures

        # First successful run should work
        with patch.object(
            tool,
            "_run_job",
            return_value="✅ Successfully triggered job 123\nRun ID: 456",
        ):
            result2 = tool._run(action="run", job_id=123)
            self.assertIn("Successfully triggered job", result2)
            self.assertEqual(tool._action_usage_counts["run"], 1)

        # Second successful run should work (within limit of 2)
        with patch.object(
            tool,
            "_run_job",
            return_value="✅ Successfully triggered job 124\nRun ID: 457",
        ):
            result3 = tool._run(action="run", job_id=124)
            self.assertIn("Successfully triggered job", result3)
            self.assertEqual(tool._action_usage_counts["run"], 2)

        # Third run should hit the limit
        result4 = tool._run(action="run", job_id=125)
        self.assertIn("⚠️ ACTION LIMIT REACHED", result4)

        # Test that other actions (list, get) always increment even on failure
        tool2 = DatabricksJobsTool(
            tool_config=self.tool_config, action_limits={"get": 1}
        )

        with patch.object(tool2, "_get_job", return_value="Error: Job not found"):
            result = tool2._run(action="get", job_id=999)
            self.assertIn("Error", result)
            self.assertEqual(
                tool2._action_usage_counts["get"], 1
            )  # Incremented even on error

        # Second get should hit limit
        result = tool2._run(action="get", job_id=998)
        self.assertIn("⚠️ ACTION LIMIT REACHED", result)

    def test_per_action_reset_execution_state(self):
        """Test that reset_execution_state resets per-action counters"""
        # Clear global tracking before test
        DatabricksJobsTool.clear_execution_tracking()

        tool = DatabricksJobsTool(
            tool_config=self.tool_config,
            action_limits={"run": 2, "get": 3},
        )

        # Use up some actions
        with patch.object(
            tool,
            "_run_job",
            return_value="✅ Successfully triggered job 123\nRun ID: 456",
        ):
            tool._run(action="run", job_id=123)
            tool._run(action="run", job_id=124)

        with patch.object(tool, "_get_job", return_value="Job details"):
            tool._run(action="get", job_id=100)
            tool._run(action="get", job_id=101)

        # Check usage before reset
        self.assertEqual(tool._action_usage_counts["run"], 2)
        self.assertEqual(tool._action_usage_counts["get"], 2)

        # Reset execution state
        reset_result = tool.reset_execution_state()
        self.assertIn("Action usage counts reset:", reset_result)
        self.assertIn("run: 2/2 → 0/2", reset_result)
        self.assertIn("get: 2/3 → 0/3", reset_result)

        # Verify counters are reset
        self.assertEqual(tool._action_usage_counts["run"], 0)
        self.assertEqual(tool._action_usage_counts["get"], 0)

        # Should be able to run again
        with patch.object(
            tool,
            "_run_job",
            return_value="✅ Successfully triggered job 125\nRun ID: 457",
        ):
            result = tool._run(action="run", job_id=125)
            self.assertIn("Successfully triggered job", result)
            self.assertIn("Action Usage: run 1/2", result)

    def test_action_limits_summary_in_error(self):
        """Test that usage summary is shown when limit is reached"""
        # Clear global tracking before test
        DatabricksJobsTool.clear_execution_tracking()

        tool = DatabricksJobsTool(
            tool_config=self.tool_config,
            action_limits={"run": 1, "get": 3, "list": None, "monitor": 5},
        )

        # Use up the run limit
        with patch.object(
            tool,
            "_run_job",
            return_value="✅ Successfully triggered job 123\nRun ID: 456",
        ):
            tool._run(action="run", job_id=123)

        # Try to run again - should show full usage summary
        result = tool._run(action="run", job_id=124)
        self.assertIn("⚠️ ACTION LIMIT REACHED", result)
        self.assertIn("Current action usage:", result)
        self.assertIn("- run: 1/1", result)
        self.assertIn("- get: 0/3", result)
        self.assertIn("- list: 0/unlimited", result)
        self.assertIn("- monitor: 0/5", result)
