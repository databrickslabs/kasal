"""create_agent basics, and redact_llm_repr hiding credentials in an LLM's repr."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.agent_builder.agent_adapter import create_agent
from tests.unit.helpers.harness_double import patch_build

from .make_agent_support import base_config, make_agent


class TestCreateAgentBasic:
    """Basic agent creation tests."""

    @pytest.mark.asyncio
    async def test_creates_agent_successfully(self):
        agent, mock_cls, _ = await make_agent()
        assert agent is not None
        mock_cls.assert_called_once()

    @pytest.mark.asyncio
    async def test_missing_role_raises(self):
        cfg = {"goal": "G", "backstory": "B"}
        with pytest.raises(ValueError, match="role"):
            await make_agent(agent_config=cfg, config={"group_id": "g1"})

    @pytest.mark.asyncio
    async def test_empty_role_raises(self):
        cfg = base_config(role="")
        with pytest.raises(ValueError, match="role"):
            await make_agent(agent_config=cfg)

    @pytest.mark.asyncio
    async def test_missing_goal_raises(self):
        cfg = {"role": "R", "backstory": "B"}
        with pytest.raises(ValueError, match="goal"):
            await make_agent(agent_config=cfg, config={"group_id": "g1"})

    @pytest.mark.asyncio
    async def test_missing_backstory_raises(self):
        cfg = {"role": "R", "goal": "G"}
        with pytest.raises(ValueError, match="backstory"):
            await make_agent(agent_config=cfg, config={"group_id": "g1"})

    @pytest.mark.asyncio
    async def test_knowledge_sources_removed_with_warning(self):
        cfg = base_config(knowledge_sources=[{"type": "pdf", "path": "/doc.pdf"}])
        agent, mock_cls, _ = await make_agent(agent_config=cfg)
        # knowledge_sources should have been stripped from config
        call_kwargs = mock_cls.call_args[1]
        assert "knowledge_sources" not in call_kwargs

    @pytest.mark.asyncio
    async def test_security_preamble_in_backstory(self):
        # Preamble lives in backstory (embedded by CrewAI's default system
        # prompt); 'system_prompt' is not a CrewAI field and must not be passed.
        agent, mock_cls, _ = await make_agent()
        call_kwargs = mock_cls.call_args[1]
        assert "system_prompt" not in call_kwargs
        assert "SECURITY INSTRUCTION" in call_kwargs.get("backstory", "")

    @pytest.mark.asyncio
    async def test_custom_system_template_prepended_with_preamble(self):
        cfg = base_config(system_template="You are a custom agent.")
        agent, mock_cls, _ = await make_agent(agent_config=cfg)
        call_kwargs = mock_cls.call_args[1]
        template = call_kwargs.get("system_template", "")
        assert "SECURITY INSTRUCTION" in template
        assert "You are a custom agent." in template

    @pytest.mark.asyncio
    async def test_allow_code_execution_hardcoded_false(self):
        cfg = base_config(allow_code_execution=True)
        agent, mock_cls, _ = await make_agent(agent_config=cfg)
        call_kwargs = mock_cls.call_args[1]
        assert call_kwargs["allow_code_execution"] is False

    @pytest.mark.asyncio
    async def test_agent_key_stored_as_attribute(self):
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
            mock_mcp.create_mcp_tools_for_agent = AsyncMock(return_value=[])
            mock_session = AsyncMock()
            mock_session.__aenter__ = AsyncMock(return_value=mock_session)
            mock_session.__aexit__ = AsyncMock(return_value=None)
            mock_sess.return_value = mock_session
            mock_agent_cls.return_value = MagicMock(llm=MagicMock())

            agent = await create_agent(
                agent_key="unique_key_123",
                agent_config=base_config(),
                config={"group_id": "grp-1"},
            )
            assert hasattr(agent, "_agent_key")
            assert agent._agent_key == "unique_key_123"


class TestRedactLlmRepr:
    """api_key must never reach the (user-downloadable) execution logs."""

    def test_redacts_api_key_and_keeps_the_rest(self):
        from src.services.agent_builder.agent_adapter import redact_llm_repr

        class FakeLLM:
            def __repr__(self):
                return (
                    "LLM(model='databricks/claude' api_key='dapi-secret-123' "
                    "api_base='https://ws.example.com')"
                )

        redacted = redact_llm_repr(FakeLLM())
        assert "dapi-secret-123" not in redacted
        assert "api_key='***REDACTED***'" in redacted
        assert "model='databricks/claude'" in redacted

    def test_tolerates_reprs_without_an_api_key(self):
        from src.services.agent_builder.agent_adapter import redact_llm_repr

        assert redact_llm_repr("plain-model-string") == "'plain-model-string'"
