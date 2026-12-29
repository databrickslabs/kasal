"""create_agent resolving the agent's tools from names, configs and MCP servers."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from tests.unit.helpers.harness_double import patch_build

from .support import BASE_CONFIG, GLOBAL_CONFIG


class TestToolResolution:

    @pytest.mark.asyncio
    async def test_tools_passed_directly_are_preserved(self):
        captured = {}

        def capture_agent(**kwargs):
            captured.update(kwargs)
            return MagicMock()

        mock_tool = MagicMock()
        mock_tool.name = "MockTool"

        with (
            patch_build(
                "src.services.execution.kernel.agent_builder",
                "agent",
                side_effect=capture_agent,
            ),
            patch(
                "src.services.llm.manager.LLMManager.configure_kasal_llm",
                new_callable=AsyncMock,
                return_value=MagicMock(),
            ),
            patch("src.db.session.routed_scoped_session") as mock_sess,
            patch(
                "src.services.tools.mcp_integration.MCPIntegration.create_mcp_tools_for_agent",
                new_callable=AsyncMock,
                return_value=[],
            ),
            patch("src.services.mcp.mcp_client.service.MCPService"),
        ):
            mock_sess.return_value.__aenter__ = AsyncMock(return_value=MagicMock())
            mock_sess.return_value.__aexit__ = AsyncMock(return_value=False)
            from src.services.agent_builder.agent_adapter import create_agent

            await create_agent(
                "k", dict(BASE_CONFIG), tools=[mock_tool], config=GLOBAL_CONFIG
            )

        assert mock_tool in captured["tools"]

    @pytest.mark.asyncio
    async def test_mcp_tools_added_to_agent_tools(self):
        captured = {}

        def capture_agent(**kwargs):
            captured.update(kwargs)
            return MagicMock()

        mcp_tool = MagicMock()
        mcp_tool.name = "MCPTool"

        with (
            patch_build(
                "src.services.execution.kernel.agent_builder",
                "agent",
                side_effect=capture_agent,
            ),
            patch(
                "src.services.llm.manager.LLMManager.configure_kasal_llm",
                new_callable=AsyncMock,
                return_value=MagicMock(),
            ),
            patch("src.db.session.routed_scoped_session") as mock_sess,
            patch(
                "src.services.tools.mcp_integration.MCPIntegration.create_mcp_tools_for_agent",
                new_callable=AsyncMock,
                return_value=[mcp_tool],
            ),
            patch("src.services.mcp.mcp_client.service.MCPService"),
        ):
            mock_sess.return_value.__aenter__ = AsyncMock(return_value=MagicMock())
            mock_sess.return_value.__aexit__ = AsyncMock(return_value=False)
            from src.services.agent_builder.agent_adapter import create_agent

            # MCP servers must be declared in tool_configs — without them the
            # helper skips the DB session + MCP integration entirely (PERF-027).
            agent_config = {**BASE_CONFIG, "tool_configs": {"MCP_SERVERS": ["server1"]}}
            await create_agent("k", agent_config, config=GLOBAL_CONFIG)

        assert mcp_tool in captured["tools"]

    @pytest.mark.asyncio
    async def test_tool_factory_creates_tool_and_adds_it(self):
        captured = {}

        def capture_agent(**kwargs):
            captured.update(kwargs)
            return MagicMock()

        mock_tool_instance = MagicMock()
        mock_tool_instance.name = "ResolvedTool"

        mock_tool_factory = MagicMock()
        mock_tool_factory.create_tool = MagicMock(return_value=mock_tool_instance)

        mock_tool_svc = AsyncMock()
        mock_tool_svc.get_tool_config_by_name = AsyncMock(return_value={})

        with (
            patch_build(
                "src.services.execution.kernel.agent_builder",
                "agent",
                side_effect=capture_agent,
            ),
            patch(
                "src.services.llm.manager.LLMManager.configure_kasal_llm",
                new_callable=AsyncMock,
                return_value=MagicMock(),
            ),
            patch("src.db.session.routed_scoped_session") as mock_sess,
            patch(
                "src.services.tools.mcp_integration.MCPIntegration.create_mcp_tools_for_agent",
                new_callable=AsyncMock,
                return_value=[],
            ),
            patch("src.services.mcp.mcp_client.service.MCPService"),
            patch(
                "src.services.execution.kernel.tool_helpers.resolve_tools_for_agent",
                new_callable=AsyncMock,
                return_value=[("ResolvedTool", {})],
            ),
        ):
            mock_sess.return_value.__aenter__ = AsyncMock(return_value=MagicMock())
            mock_sess.return_value.__aexit__ = AsyncMock(return_value=False)
            from src.services.agent_builder.agent_adapter import create_agent

            agent_config = dict(BASE_CONFIG)
            agent_config["tools"] = [99]  # Some tool ID
            await create_agent(
                "k",
                agent_config,
                config=GLOBAL_CONFIG,
                tool_service=mock_tool_svc,
                tool_factory=mock_tool_factory,
            )

        assert mock_tool_instance in captured["tools"]

    @pytest.mark.asyncio
    async def test_tool_factory_none_result_logged_not_added(self):
        captured = {}

        def capture_agent(**kwargs):
            captured.update(kwargs)
            return MagicMock()

        mock_tool_factory = MagicMock()
        mock_tool_factory.create_tool = MagicMock(return_value=None)

        mock_tool_svc = AsyncMock()
        mock_tool_svc.get_tool_config_by_name = AsyncMock(return_value={})

        with (
            patch_build(
                "src.services.execution.kernel.agent_builder",
                "agent",
                side_effect=capture_agent,
            ),
            patch(
                "src.services.llm.manager.LLMManager.configure_kasal_llm",
                new_callable=AsyncMock,
                return_value=MagicMock(),
            ),
            patch("src.db.session.routed_scoped_session") as mock_sess,
            patch(
                "src.services.tools.mcp_integration.MCPIntegration.create_mcp_tools_for_agent",
                new_callable=AsyncMock,
                return_value=[],
            ),
            patch("src.services.mcp.mcp_client.service.MCPService"),
            patch(
                "src.services.execution.kernel.tool_helpers.resolve_tools_for_agent",
                new_callable=AsyncMock,
                return_value=[("SomeTool", {})],
            ),
        ):
            mock_sess.return_value.__aenter__ = AsyncMock(return_value=MagicMock())
            mock_sess.return_value.__aexit__ = AsyncMock(return_value=False)
            from src.services.agent_builder.agent_adapter import create_agent

            agent_config = dict(BASE_CONFIG)
            agent_config["tools"] = [1]
            await create_agent(
                "k",
                agent_config,
                config=GLOBAL_CONFIG,
                tool_service=mock_tool_svc,
                tool_factory=mock_tool_factory,
            )

        # No tools from the FACTORY, since it returned None. The engine still
        # equips its own machinery (the plan tool), which is not a resolved
        # tool and must not be counted as one.
        resolved = [t for t in captured["tools"] if getattr(t, "name", "") != "todo"]
        assert resolved == []
