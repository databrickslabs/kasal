"""TaskConfig tool configuration: task tools, flow-node tools and MCP servers."""

import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.flow_builder.modules.task_adapter import TaskConfig

from .support import (
    make_mock_session_ctx,
    make_real_task_with_mock_agent,
    make_task_data,
)

pytestmark = pytest.mark.usefixtures("kasal_harness")


class TestConfigureTaskTools:

    @pytest.mark.asyncio
    async def test_task_with_no_tools(self):
        task_data = make_task_data(tools=None)
        _, agent = make_real_task_with_mock_agent()
        agent.tools = []

        session_ctx, _ = make_mock_session_ctx()

        with (
            patch("src.db.session.routed_scoped_session", return_value=session_ctx),
            patch("src.services.settings.api_keys.ApiKeysService"),
            patch(
                "src.services.flow_builder.modules.task_adapter.ToolFactory"
            ) as MockTF,
        ):
            MockTF.create = AsyncMock(return_value=MagicMock())

            await TaskConfig._configure_task_tools(task_data, agent, None)

        # No tools assigned - agent.tools should remain unchanged
        assert agent.tools == []

    @pytest.mark.asyncio
    async def test_task_with_list_of_tools(self):
        task_data = make_task_data(tools=["1", "2"])
        _, agent = make_real_task_with_mock_agent()
        agent.tools = []

        mock_tool_factory = MagicMock()
        mock_tool = MagicMock()
        mock_tool_factory.create_tool.return_value = mock_tool
        mock_tool_factory.get_tool_info.return_value = None

        session_ctx, _ = make_mock_session_ctx()

        with (
            patch("src.db.session.routed_scoped_session", return_value=session_ctx),
            patch("src.services.settings.api_keys.ApiKeysService"),
            patch(
                "src.services.flow_builder.modules.task_adapter.ToolFactory"
            ) as MockTF,
        ):
            MockTF.create = AsyncMock(return_value=mock_tool_factory)

            await TaskConfig._configure_task_tools(task_data, agent, None)

        assert agent.tools == [mock_tool, mock_tool]

    @pytest.mark.asyncio
    async def test_task_with_json_tools_string(self):
        task_data = make_task_data(tools='["tool-1"]')
        _, agent = make_real_task_with_mock_agent()
        agent.tools = []

        mock_tool_factory = MagicMock()
        mock_tool_factory.create_tool.return_value = MagicMock()
        mock_tool_factory.get_tool_info.return_value = None

        session_ctx, _ = make_mock_session_ctx()

        with (
            patch("src.db.session.routed_scoped_session", return_value=session_ctx),
            patch("src.services.settings.api_keys.ApiKeysService"),
            patch(
                "src.services.flow_builder.modules.task_adapter.ToolFactory"
            ) as MockTF,
        ):
            MockTF.create = AsyncMock(return_value=mock_tool_factory)

            await TaskConfig._configure_task_tools(task_data, agent, None)

        # 1 tool assigned
        assert len(agent.tools) >= 1

    @pytest.mark.asyncio
    async def test_task_with_invalid_json_tools_string(self):
        task_data = make_task_data(tools="not-json")
        _, agent = make_real_task_with_mock_agent()

        session_ctx, _ = make_mock_session_ctx()

        with (
            patch("src.db.session.routed_scoped_session", return_value=session_ctx),
            patch("src.services.settings.api_keys.ApiKeysService"),
            patch(
                "src.services.flow_builder.modules.task_adapter.ToolFactory"
            ) as MockTF,
        ):
            MockTF.create = AsyncMock(return_value=MagicMock())

            # Should not raise
            await TaskConfig._configure_task_tools(task_data, agent, None)

    @pytest.mark.asyncio
    async def test_task_with_empty_tools_list(self):
        task_data = make_task_data(tools=[])
        _, agent = make_real_task_with_mock_agent()
        agent.tools = []

        session_ctx, _ = make_mock_session_ctx()

        with (
            patch("src.db.session.routed_scoped_session", return_value=session_ctx),
            patch("src.services.settings.api_keys.ApiKeysService"),
            patch(
                "src.services.flow_builder.modules.task_adapter.ToolFactory"
            ) as MockTF,
        ):
            MockTF.create = AsyncMock(return_value=MagicMock())

            await TaskConfig._configure_task_tools(task_data, agent, None)

        # Empty list → agent tools unchanged
        assert agent.tools == []

    @pytest.mark.asyncio
    async def test_task_tool_factory_create_fails_continues(self):
        task_data = make_task_data(tools=["broken-tool"])
        _, agent = make_real_task_with_mock_agent()
        agent.tools = []

        mock_tool_factory = MagicMock()
        mock_tool_factory.create_tool.side_effect = Exception("tool factory error")
        mock_tool_factory.get_tool_info.return_value = None

        session_ctx, _ = make_mock_session_ctx()

        with (
            patch("src.db.session.routed_scoped_session", return_value=session_ctx),
            patch("src.services.settings.api_keys.ApiKeysService"),
            patch(
                "src.services.flow_builder.modules.task_adapter.ToolFactory"
            ) as MockTF,
        ):
            MockTF.create = AsyncMock(return_value=mock_tool_factory)

            await TaskConfig._configure_task_tools(task_data, agent, None)

        # Tool failed but agent tools not changed from empty
        assert agent.tools == []

    @pytest.mark.asyncio
    async def test_task_tool_returns_none_warning(self):
        task_data = make_task_data(tools=["null-tool"])
        _, agent = make_real_task_with_mock_agent()
        agent.tools = []

        mock_tool_factory = MagicMock()
        mock_tool_factory.create_tool.return_value = None  # Factory returns None
        mock_tool_factory.get_tool_info.return_value = None

        session_ctx, _ = make_mock_session_ctx()

        with (
            patch("src.db.session.routed_scoped_session", return_value=session_ctx),
            patch("src.services.settings.api_keys.ApiKeysService"),
            patch(
                "src.services.flow_builder.modules.task_adapter.ToolFactory"
            ) as MockTF,
        ):
            MockTF.create = AsyncMock(return_value=mock_tool_factory)

            await TaskConfig._configure_task_tools(task_data, agent, None)

        # No tools added since factory returned None
        assert agent.tools == []

    @pytest.mark.asyncio
    async def test_task_with_group_context_creates_factory_with_group_id(self):
        task_data = make_task_data(tools=[])
        _, agent = make_real_task_with_mock_agent()
        group_ctx = MagicMock()
        group_ctx.primary_group_id = "group-123"

        session_ctx, _ = make_mock_session_ctx()

        with (
            patch("src.db.session.routed_scoped_session", return_value=session_ctx),
            patch("src.services.settings.api_keys.ApiKeysService"),
            patch(
                "src.services.flow_builder.modules.task_adapter.ToolFactory"
            ) as MockTF,
        ):
            mock_tf = AsyncMock()
            MockTF.create = AsyncMock(return_value=mock_tf)

            await TaskConfig._configure_task_tools(
                task_data, agent, None, group_context=group_ctx
            )

        # factory should have been called with group_id
        MockTF.create.assert_called_once()
        call_kw = MockTF.create.call_args.kwargs
        assert call_kw.get("config", {}).get("group_id") == "group-123"

    @pytest.mark.asyncio
    async def test_task_api_keys_service_fails_fallback(self):
        """When routed_scoped_session fails for ApiKeys, falls back to basic factory."""
        task_data = make_task_data(tools=["1"])
        _, agent = make_real_task_with_mock_agent()
        agent.tools = []

        fail_ctx = MagicMock()
        fail_ctx.__aenter__ = AsyncMock(side_effect=Exception("session fail"))
        fail_ctx.__aexit__ = AsyncMock(return_value=False)

        mock_factory = MagicMock()
        mock_factory.initialize = AsyncMock()
        mock_tool = MagicMock()
        mock_factory.create_tool.return_value = mock_tool
        mock_factory.get_tool_info.return_value = None

        with (
            patch("src.db.session.routed_scoped_session", return_value=fail_ctx),
            patch("src.services.settings.api_keys.ApiKeysService"),
            patch(
                "src.services.flow_builder.modules.task_adapter.ToolFactory"
            ) as MockTF,
        ):
            MockTF.return_value = mock_factory

            await TaskConfig._configure_task_tools(task_data, agent, None)

        # Falls back to basic factory, 1 tool
        assert len(agent.tools) >= 1

    @pytest.mark.asyncio
    async def test_task_with_flow_nodes_for_tools(self):
        """When task has no tools, look in flow nodes."""
        task_id = uuid.uuid4()
        task_data = make_task_data(tools=None, id=task_id)

        flow_data = SimpleNamespace(
            nodes=[
                {
                    "id": f"task-{task_id}",
                    "type": "taskNode",
                    "data": {"tools": ["node-tool-1"]},
                }
            ]
        )

        _, agent = make_real_task_with_mock_agent()
        agent.tools = []
        mock_tool = MagicMock()
        mock_factory = MagicMock()
        mock_factory.create_tool.return_value = mock_tool
        mock_factory.get_tool_info.return_value = None

        session_ctx, _ = make_mock_session_ctx()

        with (
            patch("src.db.session.routed_scoped_session", return_value=session_ctx),
            patch("src.services.settings.api_keys.ApiKeysService"),
            patch(
                "src.services.flow_builder.modules.task_adapter.ToolFactory"
            ) as MockTF,
        ):
            MockTF.create = AsyncMock(return_value=mock_factory)

            await TaskConfig._configure_task_tools(task_data, agent, flow_data)

        assert mock_tool in agent.tools

    @pytest.mark.asyncio
    async def test_task_no_tools_no_flow_data_no_assign(self):
        """No tools in task, no flow data - no tools assigned, no error."""
        task_data = make_task_data(tools=None)
        _, agent = make_real_task_with_mock_agent()
        agent.tools = []

        session_ctx, _ = make_mock_session_ctx()

        with (
            patch("src.db.session.routed_scoped_session", return_value=session_ctx),
            patch("src.services.settings.api_keys.ApiKeysService"),
            patch(
                "src.services.flow_builder.modules.task_adapter.ToolFactory"
            ) as MockTF,
        ):
            MockTF.create = AsyncMock(return_value=MagicMock())

            await TaskConfig._configure_task_tools(task_data, agent, None)

        assert agent.tools == []
