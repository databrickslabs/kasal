"""create_task resolving tools through the tool factory and MCP, including their failures."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.agent_builder.task_adapter import create_task
from tests.unit.helpers.harness_double import patch_build

from .create_task_support import CreateTaskCase


class TestCreateTaskToolResolution(CreateTaskCase):
    """create_task resolves tools through the tool factory and MCP, including their failures."""

    @pytest.mark.asyncio
    async def test_create_task_with_mcp_servers_empty_list(
        self, mock_agent, mock_tools_list
    ):
        """Test task creation with enabled MCP servers but empty list"""
        task_config = {"description": "Test task", "expected_output": "Test output"}

        with (
            patch_build(
                "src.services.agent_builder.task_adapter", "task"
            ) as mock_task_class,
            patch("src.services.mcp.mcp_client.service.MCPService") as mock_mcp,
        ):

            # Setup UoW

            # Setup MCP service with empty servers list
            mock_mcp_service = AsyncMock()
            mock_mcp.from_unit_of_work.return_value = mock_mcp_service

            mock_response = MagicMock()
            mock_response.servers = []
            mock_mcp_service.get_enabled_servers.return_value = mock_response

            mock_task_instance = MagicMock()
            mock_task_class.return_value = mock_task_instance

            result = await create_task(
                task_key="test_task",
                task_config=task_config,
                agent=mock_agent,
                tools=mock_tools_list,
            )

            assert result == mock_task_instance

    @pytest.mark.asyncio
    async def test_create_task_tool_factory_mcp_tuple_success(
        self, mock_agent, mock_tools_list
    ):
        """Test task creation with tool factory returning MCP tuple"""
        task_config = {
            "description": "Test task",
            "expected_output": "Test output",
            "tools": [1],
        }

        mock_tool_service = AsyncMock()
        mock_tool_factory = MagicMock()

        with (
            patch_build(
                "src.services.agent_builder.task_adapter", "task"
            ) as mock_task_class,
            patch("src.services.mcp.mcp_client.service.MCPService") as mock_mcp,
            patch(
                "src.services.execution.kernel.tool_helpers.resolve_tool_ids_to_names"
            ) as mock_resolve,
        ):

            mock_mcp_service = AsyncMock()
            mock_mcp.from_unit_of_work.return_value = mock_mcp_service
            mock_mcp_service.get_enabled_servers.return_value = None

            mock_resolve.return_value = ["mcp_tool"]

            # Setup tool factory to return MCP tuple with list of tools
            mock_mcp_tool1 = MagicMock()
            mock_mcp_tool2 = MagicMock()
            mock_tool_factory.create_tool.return_value = (
                True,
                [mock_mcp_tool1, mock_mcp_tool2],
            )

            mock_task_instance = MagicMock()
            mock_task_class.return_value = mock_task_instance

            result = await create_task(
                task_key="test_task",
                task_config=task_config,
                agent=mock_agent,
                tools=mock_tools_list,
                tool_service=mock_tool_service,
                tool_factory=mock_tool_factory,
            )

            assert result == mock_task_instance
            # Verify MCP tools were added
            call_args = mock_task_class.call_args
            task_tools = call_args[1]["tools"]
            # Should have original tools plus 2 MCP tools
            assert len(task_tools) >= 2

    @pytest.mark.asyncio
    async def test_create_task_tool_factory_mcp_unexpected_format(
        self, mock_agent, mock_tools_list
    ):
        """Test task creation with unexpected MCP tools format"""
        task_config = {
            "description": "Test task",
            "expected_output": "Test output",
            "tools": [1],
        }

        mock_tool_service = AsyncMock()
        mock_tool_factory = MagicMock()

        with (
            patch_build(
                "src.services.agent_builder.task_adapter", "task"
            ) as mock_task_class,
            patch("src.services.mcp.mcp_client.service.MCPService") as mock_mcp,
            patch(
                "src.services.execution.kernel.tool_helpers.resolve_tool_ids_to_names"
            ) as mock_resolve,
        ):

            mock_mcp_service = AsyncMock()
            mock_mcp.from_unit_of_work.return_value = mock_mcp_service
            mock_mcp_service.get_enabled_servers.return_value = None

            mock_resolve.return_value = ["mcp_tool"]

            # Setup tool factory to return unexpected format
            mock_tool_factory.create_tool.return_value = (True, "unexpected_string")

            mock_task_instance = MagicMock()
            mock_task_class.return_value = mock_task_instance

            result = await create_task(
                task_key="test_task",
                task_config=task_config,
                agent=mock_agent,
                tools=mock_tools_list,
                tool_service=mock_tool_service,
                tool_factory=mock_tool_factory,
            )

            assert result == mock_task_instance

    @pytest.mark.asyncio
    async def test_create_task_tool_factory_none_result(
        self, mock_agent, mock_tools_list
    ):
        """Test task creation when tool factory returns None"""
        task_config = {
            "description": "Test task",
            "expected_output": "Test output",
            "tools": [1],
        }

        mock_tool_service = AsyncMock()
        mock_tool_factory = MagicMock()

        with (
            patch_build(
                "src.services.agent_builder.task_adapter", "task"
            ) as mock_task_class,
            patch("src.services.mcp.mcp_client.service.MCPService") as mock_mcp,
            patch(
                "src.services.execution.kernel.tool_helpers.resolve_tool_ids_to_names"
            ) as mock_resolve,
        ):

            mock_mcp_service = AsyncMock()
            mock_mcp.from_unit_of_work.return_value = mock_mcp_service
            mock_mcp_service.get_enabled_servers.return_value = None

            mock_resolve.return_value = ["test_tool"]

            # Setup tool factory to return None
            mock_tool_factory.create_tool.return_value = None

            mock_task_instance = MagicMock()
            mock_task_class.return_value = mock_task_instance

            result = await create_task(
                task_key="test_task",
                task_config=task_config,
                agent=mock_agent,
                tools=mock_tools_list,
                tool_service=mock_tool_service,
                tool_factory=mock_tool_factory,
            )

            assert result == mock_task_instance

    @pytest.mark.asyncio
    async def test_create_task_tool_factory_exception(
        self, mock_agent, mock_tools_list
    ):
        """Test task creation when tool factory raises exception"""
        task_config = {
            "description": "Test task",
            "expected_output": "Test output",
            "tools": [1],
        }

        mock_tool_service = AsyncMock()
        mock_tool_factory = MagicMock()

        with (
            patch_build(
                "src.services.agent_builder.task_adapter", "task"
            ) as mock_task_class,
            patch("src.services.mcp.mcp_client.service.MCPService") as mock_mcp,
            patch(
                "src.services.execution.kernel.tool_helpers.resolve_tool_ids_to_names"
            ) as mock_resolve,
        ):

            mock_mcp_service = AsyncMock()
            mock_mcp.from_unit_of_work.return_value = mock_mcp_service
            mock_mcp_service.get_enabled_servers.return_value = None

            mock_resolve.return_value = ["test_tool"]

            # Setup tool factory to raise exception
            mock_tool_factory.create_tool.side_effect = Exception(
                "Tool creation failed"
            )

            mock_task_instance = MagicMock()
            mock_task_class.return_value = mock_task_instance

            result = await create_task(
                task_key="test_task",
                task_config=task_config,
                agent=mock_agent,
                tools=mock_tools_list,
                tool_service=mock_tool_service,
                tool_factory=mock_tool_factory,
            )

            assert result == mock_task_instance

    @pytest.mark.asyncio
    async def test_create_task_no_tool_factory_with_names(
        self, mock_agent, mock_tools_list
    ):
        """Test task creation without tool factory but with tool names"""
        task_config = {
            "description": "Test task",
            "expected_output": "Test output",
            "tools": [1],
        }

        mock_tool_service = AsyncMock()

        with (
            patch_build(
                "src.services.agent_builder.task_adapter", "task"
            ) as mock_task_class,
            patch("src.services.mcp.mcp_client.service.MCPService") as mock_mcp,
            patch(
                "src.services.execution.kernel.tool_helpers.resolve_tool_ids_to_names"
            ) as mock_resolve,
        ):

            mock_mcp_service = AsyncMock()
            mock_mcp.from_unit_of_work.return_value = mock_mcp_service
            mock_mcp_service.get_enabled_servers.return_value = None

            mock_resolve.return_value = ["tool1", "tool2"]

            mock_task_instance = MagicMock()
            mock_task_class.return_value = mock_task_instance

            result = await create_task(
                task_key="test_task",
                task_config=task_config,
                agent=mock_agent,
                tools=mock_tools_list,
                tool_service=mock_tool_service,
                # No tool_factory provided
            )

            assert result == mock_task_instance

    @pytest.mark.asyncio
    async def test_create_task_tool_resolution_exception(
        self, mock_agent, mock_tools_list
    ):
        """Test task creation when tool resolution raises exception"""
        task_config = {
            "description": "Test task",
            "expected_output": "Test output",
            "tools": [1],
        }

        mock_tool_service = AsyncMock()
        mock_tool_factory = MagicMock()

        with (
            patch_build(
                "src.services.agent_builder.task_adapter", "task"
            ) as mock_task_class,
            patch("src.services.mcp.mcp_client.service.MCPService") as mock_mcp,
            patch(
                "src.services.execution.kernel.tool_helpers.resolve_tool_ids_to_names"
            ) as mock_resolve,
        ):

            mock_mcp_service = AsyncMock()
            mock_mcp.from_unit_of_work.return_value = mock_mcp_service
            mock_mcp_service.get_enabled_servers.return_value = None

            # Setup resolve to raise exception
            mock_resolve.side_effect = Exception("Tool resolution failed")

            mock_task_instance = MagicMock()
            mock_task_class.return_value = mock_task_instance

            result = await create_task(
                task_key="test_task",
                task_config=task_config,
                agent=mock_agent,
                tools=mock_tools_list,
                tool_service=mock_tool_service,
                tool_factory=mock_tool_factory,
            )

            assert result == mock_task_instance

    @pytest.mark.asyncio
    async def test_create_task_mcp_exception(self, mock_agent, mock_tools_list):
        """Test task creation when MCP setup raises exception"""
        # MCP_SERVERS is what gates the block: without it create_task never builds
        # MCPService at all, so the exception path would never be reached and this
        # test would pass without exercising anything.
        task_config = {
            "description": "Test task",
            "expected_output": "Test output",
            "tool_configs": {"MCP_SERVERS": {"servers": ["some-server"]}},
        }

        with (
            patch_build(
                "src.services.agent_builder.task_adapter", "task"
            ) as mock_task_class,
            patch(
                "src.services.mcp.mcp_client.service.MCPService",
                side_effect=Exception("MCP setup failed"),
            ),
            patch("src.services.agent_builder.task_adapter.logger") as mock_logger,
        ):

            mock_task_instance = MagicMock()
            mock_task_class.return_value = mock_task_instance

            result = await create_task(
                task_key="test_task",
                task_config=task_config,
                agent=mock_agent,
                tools=mock_tools_list,
            )

            # The task is still built — an MCP failure is swallowed, not fatal.
            assert result == mock_task_instance
            # Prove the MCP block was actually entered and its failure handled.
            assert any(
                "Error processing MCP servers" in str(c[0][0])
                for c in mock_logger.error.call_args_list
            ), "create_task never reached the MCP block"
