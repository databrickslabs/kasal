"""is_data_missing, and create_task building a task from its config fields."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.agent_builder.task_adapter import create_task, is_data_missing
from tests.unit.helpers.harness_double import patch_build

from .create_task_support import CreateTaskCase


class TestIsDataMissing:
    """Test the is_data_missing function"""

    def test_is_data_missing_with_task_output(self):
        """Test with TaskOutput that has pydantic model"""
        mock_output = MagicMock()
        mock_output.pydantic = MagicMock()
        mock_output.pydantic.events = [1, 2, 3]  # Less than 10

        result = is_data_missing(mock_output)
        assert result is True

    def test_is_data_missing_with_sufficient_events(self):
        """Test with TaskOutput that has sufficient events"""
        mock_output = MagicMock()
        mock_output.pydantic = MagicMock()
        mock_output.pydantic.events = list(range(15))  # More than 10

        result = is_data_missing(mock_output)
        assert result is False

    def test_is_data_missing_no_pydantic(self):
        """Test with output that has no pydantic attribute"""
        mock_output = MagicMock()
        del mock_output.pydantic  # Remove pydantic attribute

        result = is_data_missing(mock_output)
        assert result is True


class TestCreateTaskConfig(CreateTaskCase):
    """create_task builds the task from its config fields."""

    @pytest.mark.asyncio
    async def test_create_task_basic(
        self, mock_task_config, mock_agent, mock_tools_list
    ):
        """Test basic task creation"""
        with (
            patch_build(
                "src.services.agent_builder.task_adapter", "task"
            ) as mock_task_class,
            patch("src.services.mcp.mcp_client.service.MCPService") as mock_mcp,
        ):

            mock_mcp_service = AsyncMock()
            mock_mcp.from_unit_of_work.return_value = mock_mcp_service
            mock_mcp_service.get_enabled_servers.return_value = None

            mock_task_instance = MagicMock()
            mock_task_class.return_value = mock_task_instance

            result = await create_task(
                task_key="test_task",
                task_config=mock_task_config,
                agent=mock_agent,
                tools=mock_tools_list,
            )

            assert result == mock_task_instance
            mock_task_class.assert_called_once()

            # Verify the task was created with correct parameters
            call_args = mock_task_class.call_args
            assert call_args[1]["description"] == "Test task description"
            assert call_args[1]["expected_output"] == "Expected output format"
            assert call_args[1]["agent"] == mock_agent

    @pytest.mark.asyncio
    async def test_create_task_ignores_output_file_in_config(
        self, mock_agent, mock_tools_list
    ):
        """Test that output_file in task config is not passed to CrewAI Task"""
        task_config = {
            "description": "Test task",
            "expected_output": "Test output",
            "output_file": "/some/path/output.md",
        }

        with (
            patch_build(
                "src.services.agent_builder.task_adapter", "task"
            ) as mock_task_class,
            patch("src.services.mcp.mcp_client.service.MCPService") as mock_mcp,
        ):

            mock_mcp_service = AsyncMock()
            mock_mcp.from_unit_of_work.return_value = mock_mcp_service
            mock_mcp_service.get_enabled_servers.return_value = None

            mock_task_instance = MagicMock()
            mock_task_class.return_value = mock_task_instance

            result = await create_task(
                task_key="test_task",
                task_config=task_config,
                agent=mock_agent,
                tools=mock_tools_list,
            )

            assert result == mock_task_instance

            # Verify output_file was NOT set on the task
            call_args = mock_task_class.call_args
            assert "output_file" not in call_args[1]

    @pytest.mark.asyncio
    async def test_create_task_with_markdown_enabled(self, mock_agent, mock_tools_list):
        """Test task creation with markdown enabled"""
        task_config = {
            "description": "Test task",
            "expected_output": "Test output",
            "markdown": True,
        }

        with (
            patch_build(
                "src.services.agent_builder.task_adapter", "task"
            ) as mock_task_class,
            patch("src.services.mcp.mcp_client.service.MCPService") as mock_mcp,
        ):

            mock_mcp_service = AsyncMock()
            mock_mcp.from_unit_of_work.return_value = mock_mcp_service
            mock_mcp_service.get_enabled_servers.return_value = None

            mock_task_instance = MagicMock()
            mock_task_class.return_value = mock_task_instance

            result = await create_task(
                task_key="test_task",
                task_config=task_config,
                agent=mock_agent,
                tools=mock_tools_list,
            )

            assert result == mock_task_instance

            # Verify markdown instructions were added
            call_args = mock_task_class.call_args
            assert (
                "Please format your response using markdown syntax."
                in call_args[1]["description"]
            )
            assert (
                "Your response should be formatted in markdown."
                in call_args[1]["expected_output"]
            )

    @pytest.mark.asyncio
    async def test_create_task_with_optional_fields(self, mock_agent, mock_tools_list):
        """Test task creation with various optional fields"""
        task_config = {
            "description": "Test task",
            "expected_output": "Test output",
            "async_execution": True,
            "context": ["context1", "context2"],
            "human_input": True,
            "converter_cls": "SomeConverter",
            "output_json": "schema.json",
        }

        with (
            patch_build(
                "src.services.agent_builder.task_adapter", "task"
            ) as mock_task_class,
            patch("src.services.mcp.mcp_client.service.MCPService") as mock_mcp,
        ):

            mock_mcp_service = AsyncMock()
            mock_mcp.from_unit_of_work.return_value = mock_mcp_service
            mock_mcp_service.get_enabled_servers.return_value = None

            mock_task_instance = MagicMock()
            mock_task_class.return_value = mock_task_instance

            result = await create_task(
                task_key="test_task",
                task_config=task_config,
                agent=mock_agent,
                tools=mock_tools_list,
            )

            assert result == mock_task_instance

            # Verify optional fields were set
            call_args = mock_task_class.call_args
            assert call_args[1]["async_execution"] is True
            assert call_args[1]["context"] == ["context1", "context2"]
            assert call_args[1]["human_input"] is True
            assert call_args[1]["converter_cls"] == "SomeConverter"
            # output_json as string is filtered out by the implementation to avoid CrewAI validation errors
            assert "output_json" not in call_args[1]

    @pytest.mark.asyncio
    async def test_create_task_output_json_false_string(
        self, mock_agent, mock_tools_list
    ):
        """Test task creation with output_json set to string 'false'"""
        task_config = {
            "description": "Test task",
            "expected_output": "Test output",
            "output_json": "false",
        }

        with (
            patch_build(
                "src.services.agent_builder.task_adapter", "task"
            ) as mock_task_class,
            patch("src.services.mcp.mcp_client.service.MCPService") as mock_mcp,
        ):

            mock_mcp_service = AsyncMock()
            mock_mcp.from_unit_of_work.return_value = mock_mcp_service
            mock_mcp_service.get_enabled_servers.return_value = None

            mock_task_instance = MagicMock()
            mock_task_class.return_value = mock_task_instance

            result = await create_task(
                task_key="test_task",
                task_config=task_config,
                agent=mock_agent,
                tools=mock_tools_list,
            )

            assert result == mock_task_instance

            # Verify output_json was NOT set (filtered out)
            call_args = mock_task_class.call_args
            assert "output_json" not in call_args[1]
