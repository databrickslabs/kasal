"""create_agent: required fields, LLM configuration and fallback, and knowledge-source removal."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.utils.model_config import DEFAULT_ENGINE_MODEL
from tests.unit.helpers.harness_double import patch_build

from .support import BASE_CONFIG, GLOBAL_CONFIG


class TestCreateAgentValidation:

    @pytest.mark.asyncio
    async def test_missing_role_raises_value_error(self):
        from src.services.agent_builder.agent_adapter import create_agent

        bad_config = {"goal": "g", "backstory": "b"}
        with pytest.raises(ValueError, match="role"):
            await create_agent("k", bad_config, config=GLOBAL_CONFIG)

    @pytest.mark.asyncio
    async def test_missing_goal_raises_value_error(self):
        from src.services.agent_builder.agent_adapter import create_agent

        bad_config = {"role": "r", "backstory": "b"}
        with pytest.raises(ValueError, match="goal"):
            await create_agent("k", bad_config, config=GLOBAL_CONFIG)

    @pytest.mark.asyncio
    async def test_missing_backstory_raises_value_error(self):
        from src.services.agent_builder.agent_adapter import create_agent

        bad_config = {"role": "r", "goal": "g"}
        with pytest.raises(ValueError, match="backstory"):
            await create_agent("k", bad_config, config=GLOBAL_CONFIG)

    @pytest.mark.asyncio
    async def test_empty_role_raises_value_error(self):
        from src.services.agent_builder.agent_adapter import create_agent

        bad_config = {"role": "", "goal": "g", "backstory": "b"}
        with pytest.raises(ValueError, match="role"):
            await create_agent("k", bad_config, config=GLOBAL_CONFIG)


class TestCreateAgentLlmConfig:

    @pytest.mark.asyncio
    async def test_string_llm_uses_llm_manager(self):
        captured = {}

        def capture_agent(**kwargs):
            captured.update(kwargs)
            return MagicMock()

        mock_llm = MagicMock()
        agent_config = dict(BASE_CONFIG)
        agent_config["llm"] = "gpt-4"

        with (
            patch_build(
                "src.services.execution.kernel.agent_builder",
                "agent",
                side_effect=capture_agent,
            ),
            patch(
                "src.services.llm.manager.LLMManager.configure_kasal_llm",
                new_callable=AsyncMock,
                return_value=mock_llm,
            ) as mock_configure,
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

            await create_agent("k", agent_config, config=GLOBAL_CONFIG)

        mock_configure.assert_called_once_with("gpt-4", GLOBAL_CONFIG["group_id"], None)
        assert captured["llm"] is mock_llm

    @pytest.mark.asyncio
    async def test_temperature_converted_from_100_scale(self):

        with (
            patch_build(
                "src.services.execution.kernel.agent_builder",
                "agent",
                return_value=MagicMock(),
            ),
            patch(
                "src.services.llm.manager.LLMManager.configure_kasal_llm",
                new_callable=AsyncMock,
                return_value=MagicMock(),
            ) as mock_configure,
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

            agent_config = dict(BASE_CONFIG)
            agent_config["llm"] = "gpt-4"
            agent_config["temperature"] = 70  # 70/100 = 0.7
            await create_agent("k", agent_config, config=GLOBAL_CONFIG)

        # Temperature override should be 0.7
        call_args = mock_configure.call_args
        assert call_args[0][2] == pytest.approx(0.7)

    @pytest.mark.asyncio
    async def test_no_llm_in_config_uses_engine_default(self):
        captured = {}

        def capture_agent(**kwargs):
            captured.update(kwargs)
            return MagicMock()

        mock_llm = MagicMock()

        with (
            patch_build(
                "src.services.execution.kernel.agent_builder",
                "agent",
                side_effect=capture_agent,
            ),
            patch(
                "src.services.llm.manager.LLMManager.configure_kasal_llm",
                new_callable=AsyncMock,
                return_value=mock_llm,
            ) as mock_configure,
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

            # BASE_CONFIG has no 'llm' key
            await create_agent("k", dict(BASE_CONFIG), config=GLOBAL_CONFIG)

        # Should call configure_kasal_llm("gpt-4o", ...)
        mock_configure.assert_called_once()
        assert mock_configure.call_args[0][0] == DEFAULT_ENGINE_MODEL


class TestLlmFallback:

    @pytest.mark.asyncio
    async def test_llm_exception_falls_back_to_string_model(self):
        captured = {}

        def capture_agent(**kwargs):
            captured.update(kwargs)
            return MagicMock()

        agent_config = dict(BASE_CONFIG)
        agent_config["llm"] = "my-fallback-model"

        with (
            patch_build(
                "src.services.execution.kernel.agent_builder",
                "agent",
                side_effect=capture_agent,
            ),
            patch(
                "src.services.llm.manager.LLMManager.configure_kasal_llm",
                new_callable=AsyncMock,
                side_effect=Exception("LLM config failed"),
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

            await create_agent("k", agent_config, config=GLOBAL_CONFIG)

        # Fallback: llm should be the string "my-fallback-model"
        assert captured.get("llm") == "my-fallback-model"


class TestKnowledgeSourcesRemoval:

    @pytest.mark.asyncio
    async def test_knowledge_sources_removed_from_config(self):
        """Deprecated knowledge_sources key should be stripped before Agent creation."""
        captured = {}

        def capture_agent(**kwargs):
            captured.update(kwargs)
            return MagicMock()

        agent_config = dict(BASE_CONFIG)
        agent_config["knowledge_sources"] = ["some_source"]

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

            await create_agent("k", agent_config, config=GLOBAL_CONFIG)

        assert "knowledge_sources" not in captured
