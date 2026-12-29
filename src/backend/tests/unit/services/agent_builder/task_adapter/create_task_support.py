"""The shared base for the create_task suites: its task-config, agent and tool-list fixtures."""

from unittest.mock import MagicMock

import pytest


class CreateTaskCase:
    """Shared fixtures for the create_task suites: a task config, an agent and a tool list."""

    @pytest.fixture
    def mock_task_config(self):
        """Mock task configuration"""
        return {
            "description": "Test task description",
            "expected_output": "Expected output format",
        }

    @pytest.fixture
    def mock_agent(self):
        """Mock agent"""
        mock_agent = MagicMock()
        mock_agent.role = "Test Agent"
        mock_agent.name = "test_agent"
        return mock_agent

    @pytest.fixture
    def mock_tools_list(self):
        """Mock tools list"""
        mock_tool1 = MagicMock()
        mock_tool1.name = "tool1"
        mock_tool2 = MagicMock()
        mock_tool2.name = "tool2"
        return [mock_tool1, mock_tool2]
