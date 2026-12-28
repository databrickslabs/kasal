"""create_task: MCP tools, from configured MCP servers and from tool-factory tuples."""

from unittest.mock import AsyncMock, Mock, patch

import pytest

from src.services.agent_builder.task_adapter import create_task
from src.services.execution.runtime import Agent, Task
from src.services.tools.base import BaseTool
from src.services.tools.mcp_integration import MCPIntegration

pytestmark = pytest.mark.usefixtures("kasal_harness")


class TestCreateTaskMcp:
    """create_task: MCP tools, from configured MCP servers and from tool-factory tuples."""

    @pytest.mark.asyncio
    async def test_create_task_mcp_tools_unexpected_format(self):
        """Test MCP tools unexpected format warning (covers lines 428-429)."""
        task_key = "mcp_unexpected_format_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "tools": ["1"],
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

        mock_tool_service = Mock()
        mock_tool1 = Mock(title="Tool1")
        mock_tool_service.get_tool_by_id = AsyncMock(side_effect=[mock_tool1])
        mock_tool_service.get_tool_config_by_name = AsyncMock(return_value={})

        mock_tool_factory = Mock()

        # Mock tool factory to return MCP tuple with unexpected format
        mock_tool_factory.create_tool.return_value = (
            True,
            "unexpected_string_format",
        )

        task = await create_task(
            task_key,
            task_config,
            agent,
            tool_service=mock_tool_service,
            tool_factory=mock_tool_factory,
        )

        # Should continue without adding tools (unexpected format)
        assert len(task.tools) == 0

    @pytest.mark.asyncio
    async def test_create_task_mcp_tools_list_processing(self):
        """Test MCP tools list processing (covers lines 425-427)."""
        task_key = "mcp_tools_list_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "tools": ["1"],
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

        mock_tool_service = Mock()
        mock_tool1 = Mock(title="Tool1")
        mock_tool_service.get_tool_by_id = AsyncMock(side_effect=[mock_tool1])
        mock_tool_service.get_tool_config_by_name = AsyncMock(return_value={})

        mock_tool_factory = Mock()

        # Create mock MCP tools to be added
        mock_mcp_tool1 = Mock(spec=BaseTool)
        mock_mcp_tool1.name = "mcp_tool1"
        mock_mcp_tool2 = Mock(spec=BaseTool)
        mock_mcp_tool2.name = "mcp_tool2"

        # Mock tool factory to return MCP tuple with list of tools
        mock_tool_factory.create_tool.return_value = (
            True,
            [mock_mcp_tool1, mock_mcp_tool2],
        )

        task = await create_task(
            task_key,
            task_config,
            agent,
            tool_service=mock_tool_service,
            tool_factory=mock_tool_factory,
        )

        # Should add both MCP tools from the list (covers lines 425-427)
        assert len(task.tools) == 2
        assert mock_mcp_tool1 in task.tools
        assert mock_mcp_tool2 in task.tools

    @pytest.mark.asyncio
    async def test_create_task_mcp_special_tool_handling(self):
        """Test MCP special tool handling cases."""
        task_key = "mcp_special_task"
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "tools": ["1"],
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

        # Mock tool service to return a tool with ID "mcp_tool"
        mock_tool_service = Mock()
        mock_tool = Mock()
        mock_tool.title = "mcp_tool"
        mock_tool_service.get_tool_by_id = AsyncMock(return_value=mock_tool)
        mock_tool_service.get_tool_config_by_name = AsyncMock(return_value={})

        mock_tool_factory = Mock()

        # Mock special MCP tool response
        mock_tool1 = Mock(spec=BaseTool)
        mock_tool1.name = "mcp_tool1"
        mock_tool2 = Mock(spec=BaseTool)
        mock_tool2.name = "mcp_tool2"

        # Mock tool factory returning MCP tool tuple
        mock_tool_factory.create_tool.return_value = (
            True,
            [mock_tool1, mock_tool2],
        )

        task = await create_task(
            task_key,
            task_config,
            agent,
            tool_service=mock_tool_service,
            tool_factory=mock_tool_factory,
        )

        assert len(task.tools) == 2
        assert mock_tool1 in task.tools
        assert mock_tool2 in task.tools

    @pytest.mark.asyncio
    async def test_create_task_adds_tools_from_configured_mcp_servers(self):
        """MCP_SERVERS in tool_configs: the tools MCPIntegration builds land on the task."""
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "tool_configs": {"MCP_SERVERS": {"servers": ["server-a"]}},
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )
        mcp_tool = Mock(spec=BaseTool)
        mcp_tool.name = "server-a_search"
        config = {"group_id": "group-1"}

        with (
            patch("src.services.mcp.mcp_client.service.MCPService") as mcp_service,
            patch.object(
                MCPIntegration,
                "create_mcp_tools_for_task",
                AsyncMock(return_value=[mcp_tool]),
            ) as create_mcp_tools,
        ):
            task = await create_task("mcp_task", task_config, agent, config=config)

        create_mcp_tools.assert_awaited_once_with(
            task_config, "mcp_task", mcp_service.return_value, config
        )
        assert task.tools == [mcp_tool]

    @pytest.mark.asyncio
    async def test_create_task_survives_an_mcp_integration_failure(self):
        """A failing MCP integration is logged and the task is built without MCP tools."""
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "tool_configs": {"MCP_SERVERS": ["server-a"]},
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

        with (
            patch("src.services.mcp.mcp_client.service.MCPService"),
            patch.object(
                MCPIntegration,
                "create_mcp_tools_for_task",
                AsyncMock(side_effect=RuntimeError("MCP server unreachable")),
            ) as create_mcp_tools,
        ):
            task = await create_task("mcp_task", task_config, agent)

        create_mcp_tools.assert_awaited_once()
        assert isinstance(task, Task)
        assert len(task.tools) == 0

    @pytest.mark.asyncio
    async def test_create_task_without_mcp_servers_never_builds_the_mcp_service(self):
        """No MCP_SERVERS: MCPService is never built and MCPIntegration never runs."""
        task_config = {
            "description": "Task description",
            "expected_output": "Expected output",
            "tool_configs": {"GenieTool": {"spaceId": "space-1"}},
        }
        agent = Agent(
            role="TestRole", goal="Test Goal", backstory="Test Backstory", verbose=True
        )

        with (
            patch("src.services.mcp.mcp_client.service.MCPService") as mcp_service,
            patch.object(
                MCPIntegration, "create_mcp_tools_for_task", AsyncMock()
            ) as create_mcp_tools,
        ):
            task = await create_task("plain_task", task_config, agent)

        mcp_service.assert_not_called()
        create_mcp_tools.assert_not_awaited()
        assert isinstance(task, Task)
