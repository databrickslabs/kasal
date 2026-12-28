"""The base case the Databricks Jobs tool suites share."""

import os
import unittest


class JobsToolCase(unittest.TestCase):
    """The workspace config every Jobs tool test builds from (not collected on its own)."""

    def setUp(self):
        """Set up test fixtures"""
        self.tool_config = {
            "DATABRICKS_HOST": "test-workspace.cloud.databricks.com",
            "DATABRICKS_API_KEY": "test-api-key",
        }

    def tearDown(self):
        """Clean up after tests"""
        # Reset any environment variables that might have been set
        for key in ["DATABRICKS_HOST", "DATABRICKS_API_KEY", "DATABRICKS_TOKEN"]:
            if key in os.environ:
                del os.environ[key]
