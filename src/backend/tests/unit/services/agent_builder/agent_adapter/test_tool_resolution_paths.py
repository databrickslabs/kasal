"""create_agent tool resolution paths: factories, services, MCP and their failures."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.agent_builder.agent_adapter import create_agent
from tests.unit.helpers.harness_double import patch_build

from .make_agent_support import base_config


class TestCreateAgentToolResolution:
    """Tool resolution paths in create_agent."""

    @pytest.mark.asyncio
    async def test_with_tool_service_resolves_tools(self):
        cfg = base_config(tools=["tool-id-1", "tool-id-2"])

        mock_tool_svc = MagicMock()
        mock_tool_svc.get_tool_config_by_name = AsyncMock(return_value={})
        mock_tool_factory = MagicMock()
        mock_tool_instance = MagicMock()
        mock_tool_instance.name = "SearchTool"
        mock_tool_factory.create_tool = MagicMock(return_value=mock_tool_instance)

        with (
            patch("src.services.llm.manager.LLMManager") as mock_lm,
            patch("src.services.tools.mcp_integration.MCPIntegration") as mock_mcp,
            patch("src.db.session.routed_scoped_session") as mock_sess,
            patch("src.services.mcp.mcp_client.service.MCPService"),
            patch_build(
                "src.services.execution.kernel.agent_builder", "agent"
            ) as mock_agent_cls,
            patch(
                "src.services.execution.kernel.tool_helpers.resolve_tools_for_agent",
                new_callable=AsyncMock,
            ) as mock_resolve,
        ):

            mock_lm.configure_kasal_llm = AsyncMock(return_value=MagicMock())
            mock_mcp.create_mcp_tools_for_agent = AsyncMock(return_value=[])
            mock_session = AsyncMock()
            mock_session.__aenter__ = AsyncMock(return_value=mock_session)
            mock_session.__aexit__ = AsyncMock(return_value=None)
            mock_sess.return_value = mock_session
            mock_agent_cls.return_value = MagicMock(llm=MagicMock())
            mock_resolve.return_value = [(name, {}) for name in ["SearchTool"]]

            await create_agent(
                agent_key="tool-agent",
                agent_config=cfg,
                config={"group_id": "grp-1"},
                tool_service=mock_tool_svc,
                tool_factory=mock_tool_factory,
            )

        mock_resolve.assert_called_once()
        mock_tool_factory.create_tool.assert_called_with(
            "SearchTool",
            result_as_answer=False,
            tool_config_override={},
        )

    @pytest.mark.asyncio
    async def test_mcp_tuple_tool_expanded(self):
        cfg = base_config(tools=["mcp-tool-id"])

        mock_tool_svc = MagicMock()
        mock_tool_svc.get_tool_config_by_name = AsyncMock(return_value={})
        mock_tool_factory = MagicMock()
        mcp_sub1 = MagicMock(name="mcp_sub1")
        mcp_sub2 = MagicMock(name="mcp_sub2")
        mock_tool_factory.create_tool = MagicMock(
            return_value=(True, [mcp_sub1, mcp_sub2])
        )

        with (
            patch("src.services.llm.manager.LLMManager") as mock_lm,
            patch("src.services.tools.mcp_integration.MCPIntegration") as mock_mcp,
            patch("src.db.session.routed_scoped_session") as mock_sess,
            patch("src.services.mcp.mcp_client.service.MCPService"),
            patch_build(
                "src.services.execution.kernel.agent_builder", "agent"
            ) as mock_agent_cls,
            patch(
                "src.services.execution.kernel.tool_helpers.resolve_tools_for_agent",
                new_callable=AsyncMock,
            ) as mock_resolve,
        ):

            mock_lm.configure_kasal_llm = AsyncMock(return_value=MagicMock())
            mock_mcp.create_mcp_tools_for_agent = AsyncMock(return_value=[])
            mock_session = AsyncMock()
            mock_session.__aenter__ = AsyncMock(return_value=mock_session)
            mock_session.__aexit__ = AsyncMock(return_value=None)
            mock_sess.return_value = mock_session
            mock_agent_cls.return_value = MagicMock(llm=MagicMock())
            mock_resolve.return_value = [(name, {}) for name in ["MCPTool"]]

            await create_agent(
                agent_key="mcp-agent",
                agent_config=cfg,
                config={"group_id": "grp-1"},
                tool_service=mock_tool_svc,
                tool_factory=mock_tool_factory,
            )

        call_kwargs = mock_agent_cls.call_args[1]
        tools_list = call_kwargs.get("tools", [])
        assert mcp_sub1 in tools_list
        assert mcp_sub2 in tools_list

    @pytest.mark.asyncio
    async def test_tool_none_logs_error(self):
        cfg = base_config(tools=["missing-tool-id"])

        mock_tool_svc = MagicMock()
        mock_tool_svc.get_tool_config_by_name = AsyncMock(return_value={})
        mock_tool_factory = MagicMock()
        mock_tool_factory.create_tool = MagicMock(return_value=None)

        with (
            patch("src.services.llm.manager.LLMManager") as mock_lm,
            patch("src.services.tools.mcp_integration.MCPIntegration") as mock_mcp,
            patch("src.db.session.routed_scoped_session") as mock_sess,
            patch("src.services.mcp.mcp_client.service.MCPService"),
            patch_build(
                "src.services.execution.kernel.agent_builder", "agent"
            ) as mock_agent_cls,
            patch(
                "src.services.execution.kernel.tool_helpers.resolve_tools_for_agent",
                new_callable=AsyncMock,
            ) as mock_resolve,
        ):

            mock_lm.configure_kasal_llm = AsyncMock(return_value=MagicMock())
            mock_mcp.create_mcp_tools_for_agent = AsyncMock(return_value=[])
            mock_session = AsyncMock()
            mock_session.__aenter__ = AsyncMock(return_value=mock_session)
            mock_session.__aexit__ = AsyncMock(return_value=None)
            mock_sess.return_value = mock_session
            mock_agent_cls.return_value = MagicMock(llm=MagicMock())
            mock_resolve.return_value = [(name, {}) for name in ["MissingTool"]]

            await create_agent(
                agent_key="missing-tool-agent",
                agent_config=cfg,
                config={"group_id": "grp-1"},
                tool_service=mock_tool_svc,
                tool_factory=mock_tool_factory,
            )
        # None tools should not appear in tools list
        call_kwargs = mock_agent_cls.call_args[1]
        for t in call_kwargs.get("tools", []):
            assert t is not None

    @pytest.mark.asyncio
    async def test_no_tool_factory_uses_tool_names(self):
        cfg = base_config(tools=["tool-id-abc"])

        mock_tool_svc = MagicMock()
        mock_tool_svc.get_tool_config_by_name = AsyncMock(return_value={})

        with (
            patch("src.services.llm.manager.LLMManager") as mock_lm,
            patch("src.services.tools.mcp_integration.MCPIntegration") as mock_mcp,
            patch("src.db.session.routed_scoped_session") as mock_sess,
            patch("src.services.mcp.mcp_client.service.MCPService"),
            patch_build(
                "src.services.execution.kernel.agent_builder", "agent"
            ) as mock_agent_cls,
            patch(
                "src.services.execution.kernel.tool_helpers.resolve_tools_for_agent",
                new_callable=AsyncMock,
            ) as mock_resolve,
        ):

            mock_lm.configure_kasal_llm = AsyncMock(return_value=MagicMock())
            mock_mcp.create_mcp_tools_for_agent = AsyncMock(return_value=[])
            mock_session = AsyncMock()
            mock_session.__aenter__ = AsyncMock(return_value=mock_session)
            mock_session.__aexit__ = AsyncMock(return_value=None)
            mock_sess.return_value = mock_session
            mock_agent_cls.return_value = MagicMock(llm=MagicMock())
            mock_resolve.return_value = [(name, {}) for name in ["SomeToolName"]]

            await create_agent(
                agent_key="no-factory-agent",
                agent_config=cfg,
                config={"group_id": "grp-1"},
                tool_service=mock_tool_svc,
                tool_factory=None,  # No factory
            )
        # Should include tool names as fallback
        call_kwargs = mock_agent_cls.call_args[1]
        tools_list = call_kwargs.get("tools", [])
        assert "SomeToolName" in tools_list
