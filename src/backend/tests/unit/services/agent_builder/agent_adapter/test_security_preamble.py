"""The security preamble: its text, and create_agent injecting it into the backstory."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from tests.unit.helpers.harness_double import patch_build

from .support import BASE_CONFIG, GLOBAL_CONFIG


class TestBuildSecurityPreamble:

    def test_returns_non_empty_string(self):
        from src.services.agent_builder.agent_adapter import _build_security_preamble

        result = _build_security_preamble()
        assert isinstance(result, str)
        assert len(result) > 0

    def test_contains_security_instruction(self):
        from src.services.agent_builder.agent_adapter import _build_security_preamble

        result = _build_security_preamble()
        assert "SECURITY" in result.upper() or "security" in result.lower()

    def test_mentions_injection(self):
        from src.services.agent_builder.agent_adapter import _build_security_preamble

        result = _build_security_preamble()
        assert "injection" in result.lower() or "inject" in result.lower()

    def test_mentions_untrusted_data(self):
        from src.services.agent_builder.agent_adapter import _build_security_preamble

        result = _build_security_preamble()
        assert "untrusted" in result.lower() or "external" in result.lower()

    def test_idempotent_returns_same_value_each_call(self):
        from src.services.agent_builder.agent_adapter import _build_security_preamble

        assert _build_security_preamble() == _build_security_preamble()

    def test_returns_preamble_string(self):
        from src.services.agent_builder.agent_adapter import (
            _SECURITY_PREAMBLE,
            _build_security_preamble,
        )

        result = _build_security_preamble()
        assert isinstance(result, str)
        assert "SECURITY" in result
        assert result == _SECURITY_PREAMBLE


class TestSecurityPreambleInjection:

    @pytest.mark.asyncio
    async def test_system_prompt_starts_with_preamble_no_template(self):
        from src.services.agent_builder.agent_adapter import (
            _build_security_preamble,
            create_agent,
        )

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

            await create_agent("test_key", dict(BASE_CONFIG), config=GLOBAL_CONFIG)

        preamble = _build_security_preamble()
        # The preamble lives in backstory (embedded by CrewAI's default system
        # prompt); 'system_prompt' is not a CrewAI Agent field and was being
        # silently dropped by Pydantic.
        assert "system_prompt" not in captured
        assert captured["backstory"].startswith(preamble)

    @pytest.mark.asyncio
    async def test_system_prompt_prepends_preamble_to_custom_template(self):
        from src.services.agent_builder.agent_adapter import (
            _build_security_preamble,
            create_agent,
        )

        custom_template = "You are a helpful assistant."
        captured = {}

        def capture_agent(**kwargs):
            captured.update(kwargs)
            return MagicMock()

        agent_config = dict(BASE_CONFIG)
        agent_config["system_template"] = custom_template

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
            await create_agent("test_key", agent_config, config=GLOBAL_CONFIG)

        preamble = _build_security_preamble()
        assert captured["system_template"].startswith(preamble)
        assert custom_template in captured["system_template"]

    @pytest.mark.asyncio
    async def test_allow_code_execution_always_false(self):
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

            # Even if agent config says True, it must be forced to False
            agent_config = dict(BASE_CONFIG)
            agent_config["allow_code_execution"] = True
            await create_agent("test_key", agent_config, config=GLOBAL_CONFIG)

        assert captured.get("allow_code_execution") is False
