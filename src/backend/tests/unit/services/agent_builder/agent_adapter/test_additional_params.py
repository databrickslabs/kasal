"""create_agent passing optional agent parameters through to the agent."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.agent_builder.agent_adapter import create_agent
from tests.unit.helpers.harness_double import patch_build

from .make_agent_support import base_config, make_agent


class TestCreateAgentAdditionalParams:
    """Test optional/additional parameter handling."""

    @pytest.mark.asyncio
    async def test_max_iter_param(self):
        cfg = base_config(max_iter=20)
        agent, mock_cls, _ = await make_agent(agent_config=cfg)
        call_kwargs = mock_cls.call_args[1]
        assert call_kwargs.get("max_iter") == 20

    @pytest.mark.asyncio
    async def test_max_rpm_param(self):
        cfg = base_config(max_rpm=10)
        agent, mock_cls, _ = await make_agent(agent_config=cfg)
        call_kwargs = mock_cls.call_args[1]
        assert call_kwargs.get("max_rpm") == 10

    @pytest.mark.asyncio
    async def test_memory_param(self):
        cfg = base_config(memory=True)
        agent, mock_cls, _ = await make_agent(agent_config=cfg)
        call_kwargs = mock_cls.call_args[1]
        assert (
            "memory" not in call_kwargs
        )  # memory is deliberately NOT propagated to the Agent

    @pytest.mark.asyncio
    async def test_reasoning_param(self):
        cfg = base_config(reasoning=True, max_reasoning_attempts=3)
        agent, mock_cls, _ = await make_agent(agent_config=cfg)
        call_kwargs = mock_cls.call_args[1]
        # Reasoning is the MODEL's native reasoning budget, set on the agent's LLM —
        # NOT an Agent kwarg. The removed CrewAI planner/replan loop took
        # planning_config / max_reasoning_attempts with it.
        assert "reasoning" not in call_kwargs
        assert "max_reasoning_attempts" not in call_kwargs
        assert "planning_config" not in call_kwargs

    @pytest.mark.asyncio
    async def test_inject_date_param(self):
        cfg = base_config(inject_date=True, date_format="%Y-%m-%d")
        agent, mock_cls, _ = await make_agent(agent_config=cfg)
        call_kwargs = mock_cls.call_args[1]
        assert call_kwargs.get("inject_date") is True

    @pytest.mark.asyncio
    async def test_prompt_template_param(self):
        # prompt_template is the real CrewAI field name (task_prompt was
        # silently dropped by Pydantic).
        cfg = base_config(prompt_template="Custom prompt {task}")
        agent, mock_cls, _ = await make_agent(agent_config=cfg)
        call_kwargs = mock_cls.call_args[1]
        assert call_kwargs.get("prompt_template") == "Custom prompt {task}"

    @pytest.mark.asyncio
    async def test_response_template_param(self):
        # response_template is the real CrewAI field name (format_prompt was
        # silently dropped by Pydantic).
        cfg = base_config(response_template="Response: {response}")
        agent, mock_cls, _ = await make_agent(agent_config=cfg)
        call_kwargs = mock_cls.call_args[1]
        assert call_kwargs.get("response_template") == "Response: {response}"

    @pytest.mark.asyncio
    async def test_genie_tool_debug_logging(self):
        cfg = base_config(
            tools=["genie-id"],
            tool_configs={"GenieTool": {"spaceId": "space-123"}},
        )
        mock_tool_svc = MagicMock()
        mock_tool_svc.get_tool_config_by_name = AsyncMock(return_value={})
        mock_tool_factory = MagicMock()
        mock_genie = MagicMock(name="GenieTool")
        mock_tool_factory.create_tool = MagicMock(return_value=mock_genie)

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
            mock_resolve.return_value = [(name, {}) for name in ["GenieTool"]]

            await create_agent(
                agent_key="genie-agent",
                agent_config=cfg,
                config={"group_id": "grp-1"},
                tool_service=mock_tool_svc,
                tool_factory=mock_tool_factory,
            )
        # GenieTool override applied
        mock_tool_factory.create_tool.assert_called_with(
            "GenieTool",
            result_as_answer=False,
            tool_config_override={"spaceId": "space-123"},
        )

    @pytest.mark.asyncio
    async def test_mcp_tools_error_continues(self):
        cfg = base_config()

        with (
            patch("src.services.llm.manager.LLMManager") as mock_lm,
            patch("src.services.tools.mcp_integration.MCPIntegration") as mock_mcp,
            patch("src.db.session.routed_scoped_session") as mock_sess,
            patch("src.services.mcp.mcp_client.service.MCPService"),
            patch_build(
                "src.services.execution.kernel.agent_builder", "agent"
            ) as mock_agent_cls,
        ):

            mock_lm.configure_kasal_llm = AsyncMock(return_value=MagicMock())
            mock_mcp.create_mcp_tools_for_agent = AsyncMock(
                side_effect=Exception("MCP error")
            )
            mock_session = AsyncMock()
            mock_session.__aenter__ = AsyncMock(return_value=mock_session)
            mock_session.__aexit__ = AsyncMock(return_value=None)
            mock_sess.return_value = mock_session
            mock_agent_cls.return_value = MagicMock(llm=MagicMock())

            # Should not raise
            agent = await create_agent(
                agent_key="mcp-error-agent",
                agent_config=cfg,
                config={"group_id": "grp-1"},
            )
        assert agent is not None

    @pytest.mark.asyncio
    async def test_tool_resolution_exception_does_not_fail(self):
        cfg = base_config(tools=["tool-err-id"])

        mock_tool_svc = MagicMock()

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
            mock_resolve.side_effect = Exception("tool svc crash")

            # Should not raise
            agent = await create_agent(
                agent_key="resolve-err",
                agent_config=cfg,
                config={"group_id": "grp-1"},
                tool_service=mock_tool_svc,
            )
        assert agent is not None
