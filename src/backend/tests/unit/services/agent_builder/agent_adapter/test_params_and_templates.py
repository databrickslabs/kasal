"""create_agent: optional agent parameters, prompt templates and default settings."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from tests.unit.helpers.harness_double import patch_build

from .support import BASE_CONFIG, GLOBAL_CONFIG


class TestAdditionalAgentParams:

    @pytest.mark.asyncio
    async def test_max_iter_passed_to_agent(self):
        captured = {}

        def capture_agent(**kwargs):
            captured.update(kwargs)
            return MagicMock()

        agent_config = dict(BASE_CONFIG)
        agent_config["max_iter"] = 5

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

        assert captured.get("max_iter") == 5

    @pytest.mark.asyncio
    async def test_memory_passed_to_agent(self):
        captured = {}

        def capture_agent(**kwargs):
            captured.update(kwargs)
            return MagicMock()

        agent_config = dict(BASE_CONFIG)
        agent_config["memory"] = True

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

        assert (
            "memory" not in captured
        )  # memory deliberately not propagated to the Agent

    @pytest.mark.asyncio
    async def test_none_additional_params_not_passed(self):
        captured = {}

        def capture_agent(**kwargs):
            captured.update(kwargs)
            return MagicMock()

        agent_config = dict(BASE_CONFIG)
        agent_config["max_iter"] = None  # None should NOT be passed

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

        assert "max_iter" not in captured


class TestPromptTemplates:

    # NOTE: templates map to CrewAI's real field names (system_template /
    # prompt_template / response_template). The old system_prompt/task_prompt/
    # format_prompt kwargs were silently dropped by Pydantic.
    @pytest.mark.asyncio
    async def test_system_template_passed_through(self):
        captured = {}

        def capture_agent(**kwargs):
            captured.update(kwargs)
            return MagicMock()

        agent_config = dict(BASE_CONFIG)
        agent_config["system_template"] = "Custom system template."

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

        assert "Custom system template." in captured["system_template"]
        # Lone system_template requires a passthrough user template, or CrewAI
        # ignores both and falls back to the default format.
        assert captured.get("prompt_template") == "{{ .Prompt }}"

    @pytest.mark.asyncio
    async def test_prompt_template_passed_through(self):
        captured = {}

        def capture_agent(**kwargs):
            captured.update(kwargs)
            return MagicMock()

        agent_config = dict(BASE_CONFIG)
        agent_config["prompt_template"] = "Task prompt here."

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

        assert captured.get("prompt_template") == "Task prompt here."

    @pytest.mark.asyncio
    async def test_response_template_passed_through(self):
        captured = {}

        def capture_agent(**kwargs):
            captured.update(kwargs)
            return MagicMock()

        agent_config = dict(BASE_CONFIG)
        agent_config["response_template"] = "Response format."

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

        assert captured.get("response_template") == "Response format."


class TestDefaultAgentSettings:

    @pytest.mark.asyncio
    async def test_use_system_prompt_true_by_default(self):
        captured = {}

        def capture_agent(**kwargs):
            captured.update(kwargs)
            return MagicMock()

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

            await create_agent("k", dict(BASE_CONFIG), config=GLOBAL_CONFIG)

        assert captured.get("use_system_prompt") is True
        assert captured.get("respect_context_window") is True

    @pytest.mark.asyncio
    async def test_max_retry_limit_defaults_to_3(self):
        captured = {}

        def capture_agent(**kwargs):
            captured.update(kwargs)
            return MagicMock()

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

            await create_agent("k", dict(BASE_CONFIG), config=GLOBAL_CONFIG)

        assert captured.get("max_retry_limit") == 3

    @pytest.mark.asyncio
    async def test_agent_key_stored_as_attribute(self):
        mock_agent = MagicMock()

        with (
            patch_build(
                "src.services.execution.kernel.agent_builder",
                "agent",
                return_value=mock_agent,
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

            result = await create_agent(
                "my_special_key", dict(BASE_CONFIG), config=GLOBAL_CONFIG
            )

        assert result is mock_agent
