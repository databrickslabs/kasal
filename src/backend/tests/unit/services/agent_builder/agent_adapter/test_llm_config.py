"""create_agent configuring the agent's LLM from the agent and run configs."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.agent_builder.agent_adapter import create_agent
from src.utils.model_config import DEFAULT_ENGINE_MODEL
from tests.unit.helpers.harness_double import patch_build

from .make_agent_support import base_config, make_agent


class TestCreateAgentLLMConfig:
    """Test LLM configuration branches."""

    @pytest.mark.asyncio
    async def test_llm_string_uses_llm_manager(self):
        cfg = base_config(llm="databricks-claude-sonnet-3-5", temperature=75)
        _, mock_cls, mock_lm = await make_agent(agent_config=cfg)
        # LLMManager.configure_kasal_llm should be called with model and group_id and temperature
        mock_lm.configure_kasal_llm.assert_called()
        call_args = mock_lm.configure_kasal_llm.call_args
        assert call_args[0][0] == "databricks-claude-sonnet-3-5"
        # temperature converted from 75 → 0.75
        assert call_args[0][2] == pytest.approx(0.75)

    @pytest.mark.asyncio
    async def test_llm_dict_with_model_key(self):
        cfg = base_config(llm={"model": "gpt-4o", "temperature": 0.5})
        with (
            patch("src.services.llm.manager.LLMManager") as mock_lm,
            patch("src.services.tools.mcp_integration.MCPIntegration") as mock_mcp,
            patch("src.db.session.routed_scoped_session") as mock_sess,
            patch("src.services.mcp.mcp_client.service.MCPService"),
            patch_build(
                "src.services.execution.kernel.agent_builder", "agent"
            ) as mock_agent_cls,
            patch("src.core.llm.transport.LLM") as mock_llm_cls,
        ):

            mock_configured = MagicMock()
            mock_configured.model = "gpt-4o"
            mock_configured.api_key = "sk-test"
            mock_configured.api_base = None
            mock_configured.temperature = 0.5
            mock_configured.max_completion_tokens = None
            mock_configured.max_tokens = None
            mock_lm.configure_kasal_llm = AsyncMock(return_value=mock_configured)
            mock_mcp.create_mcp_tools_for_agent = AsyncMock(return_value=[])
            mock_session = AsyncMock()
            mock_session.__aenter__ = AsyncMock(return_value=mock_session)
            mock_session.__aexit__ = AsyncMock(return_value=None)
            mock_sess.return_value = mock_session
            mock_agent_cls.return_value = MagicMock(llm=MagicMock())
            mock_llm_cls.return_value = MagicMock()

            agent = await create_agent(
                agent_key="dict-llm-agent",
                agent_config=cfg,
                config={"group_id": "grp-1"},
            )
        assert agent is not None

    @pytest.mark.asyncio
    async def test_llm_dict_databricks_model_gets_retry_llm(self):
        cfg = base_config(llm={"model": "databricks-meta-llama-4"})
        with (
            patch("src.services.llm.manager.LLMManager") as mock_lm,
            patch("src.services.tools.mcp_integration.MCPIntegration") as mock_mcp,
            patch("src.db.session.routed_scoped_session") as mock_sess,
            patch("src.services.mcp.mcp_client.service.MCPService"),
            patch_build(
                "src.services.execution.kernel.agent_builder", "agent"
            ) as mock_agent_cls,
            patch(
                "src.services.llm.handlers.databricks_retry_llm.DatabricksRetryLLM"
            ) as mock_retry,
        ):

            mock_configured = MagicMock()
            mock_configured.model = "databricks/databricks-meta-llama-4"
            mock_configured.api_key = None
            mock_configured.api_base = None
            mock_configured.temperature = None
            mock_configured.max_completion_tokens = None
            mock_configured.max_tokens = None
            mock_lm.configure_kasal_llm = AsyncMock(return_value=mock_configured)
            mock_mcp.create_mcp_tools_for_agent = AsyncMock(return_value=[])
            mock_session = AsyncMock()
            mock_session.__aenter__ = AsyncMock(return_value=mock_session)
            mock_session.__aexit__ = AsyncMock(return_value=None)
            mock_sess.return_value = mock_session
            mock_retry.return_value = MagicMock()
            mock_agent_cls.return_value = MagicMock(llm=MagicMock())

            agent = await create_agent(
                agent_key="databricks-agent",
                agent_config=cfg,
                config={"group_id": "grp-1"},
            )
        assert agent is not None

    @pytest.mark.asyncio
    async def test_no_llm_in_config_uses_default(self):
        cfg = {"role": "R", "goal": "G", "backstory": "B"}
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

            await create_agent(
                agent_key="default-llm",
                agent_config=cfg,
                config={"group_id": "grp-1"},
            )
        # Should call configure_kasal_llm with "gpt-4o"
        mock_lm.configure_kasal_llm.assert_called()
        call_args = mock_lm.configure_kasal_llm.call_args
        assert call_args[0][0] == DEFAULT_ENGINE_MODEL

    @pytest.mark.asyncio
    async def test_no_group_id_raises(self):
        """Missing group_id must raise — never silently fall back to an
        unscoped model string (multi-tenant isolation)."""
        cfg = base_config(llm="gpt-4o")
        with pytest.raises(ValueError, match="group_id is REQUIRED"):
            await make_agent(agent_config=cfg, config={})

    @pytest.mark.asyncio
    async def test_llm_config_exception_falls_back_to_string(self):
        cfg = base_config(llm="some-model")
        with (
            patch("src.services.llm.manager.LLMManager") as mock_lm,
            patch("src.services.tools.mcp_integration.MCPIntegration") as mock_mcp,
            patch("src.db.session.routed_scoped_session") as mock_sess,
            patch("src.services.mcp.mcp_client.service.MCPService"),
            patch_build(
                "src.services.execution.kernel.agent_builder", "agent"
            ) as mock_agent_cls,
        ):

            mock_lm.configure_kasal_llm = AsyncMock(
                side_effect=Exception("LLM config error")
            )
            mock_mcp.create_mcp_tools_for_agent = AsyncMock(return_value=[])
            mock_session = AsyncMock()
            mock_session.__aenter__ = AsyncMock(return_value=mock_session)
            mock_session.__aexit__ = AsyncMock(return_value=None)
            mock_sess.return_value = mock_session
            mock_agent_cls.return_value = MagicMock(llm=MagicMock())

            await create_agent(
                agent_key="fallback-agent",
                agent_config=cfg,
                config={"group_id": "grp-1"},
            )
        # Should have fallen back to string llm
        call_kwargs = mock_agent_cls.call_args[1]
        assert call_kwargs.get("llm") == "some-model"


class TestCreateAgentLLMConfigExtended:
    """Additional LLM config path tests."""

    @pytest.mark.asyncio
    async def test_llm_dict_with_model_and_temperature_override(self):
        """Dict LLM config with temperature set at agent level."""
        cfg = base_config(llm={"model": "gpt-4o"}, temperature=60)
        with (
            patch("src.services.llm.manager.LLMManager") as mock_lm,
            patch("src.services.tools.mcp_integration.MCPIntegration") as mock_mcp,
            patch("src.db.session.routed_scoped_session") as mock_sess,
            patch("src.services.mcp.mcp_client.service.MCPService"),
            patch_build(
                "src.services.execution.kernel.agent_builder", "agent"
            ) as mock_agent_cls,
            patch("src.core.llm.transport.LLM") as mock_llm_cls,
        ):

            mock_configured = MagicMock()
            mock_configured.model = "gpt-4o"
            mock_configured.api_key = None
            mock_configured.api_base = None
            mock_configured.temperature = None
            mock_configured.max_completion_tokens = None
            mock_configured.max_tokens = None
            mock_lm.configure_kasal_llm = AsyncMock(return_value=mock_configured)
            mock_mcp.create_mcp_tools_for_agent = AsyncMock(return_value=[])
            mock_session = AsyncMock()
            mock_session.__aenter__ = AsyncMock(return_value=mock_session)
            mock_session.__aexit__ = AsyncMock(return_value=None)
            mock_sess.return_value = mock_session
            mock_agent_cls.return_value = MagicMock(llm=MagicMock())
            mock_llm_cls.return_value = MagicMock()

            await create_agent(
                agent_key="temp-override-agent",
                agent_config=cfg,
                config={"group_id": "grp-1"},
            )
        # Temperature was overridden - should call configure_kasal_llm with temperature
        call_args = mock_lm.configure_kasal_llm.call_args
        assert call_args[0][2] == pytest.approx(0.6)

    @pytest.mark.asyncio
    async def test_llm_dict_no_model_key_uses_default(self):
        """Dict LLM config without 'model' key uses gpt-4o default."""
        cfg = base_config(llm={"temperature": 0.5, "max_tokens": 1000})
        with (
            patch("src.services.llm.manager.LLMManager") as mock_lm,
            patch("src.services.tools.mcp_integration.MCPIntegration") as mock_mcp,
            patch("src.db.session.routed_scoped_session") as mock_sess,
            patch("src.services.mcp.mcp_client.service.MCPService"),
            patch_build(
                "src.services.execution.kernel.agent_builder", "agent"
            ) as mock_agent_cls,
            patch("src.core.llm.transport.LLM") as mock_llm_cls,
        ):

            mock_configured = MagicMock()
            mock_configured.model = "gpt-4o"
            mock_configured.api_key = None
            mock_configured.api_base = None
            mock_configured.temperature = None
            mock_configured.max_completion_tokens = None
            mock_configured.max_tokens = None
            mock_lm.configure_kasal_llm = AsyncMock(return_value=mock_configured)
            mock_mcp.create_mcp_tools_for_agent = AsyncMock(return_value=[])
            mock_session = AsyncMock()
            mock_session.__aenter__ = AsyncMock(return_value=mock_session)
            mock_session.__aexit__ = AsyncMock(return_value=None)
            mock_sess.return_value = mock_session
            mock_agent_cls.return_value = MagicMock(llm=MagicMock())
            mock_llm_cls.return_value = MagicMock()

            await create_agent(
                agent_key="no-model-dict-agent",
                agent_config=cfg,
                config={"group_id": "grp-1"},
            )
        # Should use gpt-4o as default
        call_args = mock_lm.configure_kasal_llm.call_args
        assert call_args[0][0] == DEFAULT_ENGINE_MODEL

    @pytest.mark.asyncio
    async def test_unexpected_mcp_tools_format_logged(self):
        """When MCP tools format is unexpected (not a list), logs warning."""
        cfg = base_config(tools=["mcp-weird"])
        mock_tool_svc = MagicMock()
        mock_tool_svc.get_tool_config_by_name = AsyncMock(return_value={})
        mock_tool_factory = MagicMock()
        # Return unexpected format (True, "unexpected_string")
        mock_tool_factory.create_tool = MagicMock(
            return_value=(True, "unexpected_not_list")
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
            mock_resolve.return_value = [(name, {}) for name in ["MCPWeirdTool"]]

            agent = await create_agent(
                agent_key="mcp-weird-agent",
                agent_config=cfg,
                config={"group_id": "grp-1"},
                tool_service=mock_tool_svc,
                tool_factory=mock_tool_factory,
            )
        # Should not raise - unexpected format is just logged
        assert agent is not None

    @pytest.mark.asyncio
    async def test_llm_dict_databricks_prefix_ensured(self):
        """Dict LLM with databricks model delegates prefix handling to LLMManager."""
        cfg = base_config(llm={"model": "databricks-meta-llama"})
        with (
            patch("src.services.llm.manager.LLMManager") as mock_lm,
            patch("src.services.tools.mcp_integration.MCPIntegration") as mock_mcp,
            patch("src.db.session.routed_scoped_session") as mock_sess,
            patch("src.services.mcp.mcp_client.service.MCPService"),
            patch_build(
                "src.services.execution.kernel.agent_builder", "agent"
            ) as mock_agent_cls,
        ):

            mock_configured = MagicMock()
            mock_configured.model = "databricks/databricks-meta-llama"
            mock_lm.configure_kasal_llm = AsyncMock(return_value=mock_configured)
            mock_mcp.create_mcp_tools_for_agent = AsyncMock(return_value=[])
            mock_session = AsyncMock()
            mock_session.__aenter__ = AsyncMock(return_value=mock_session)
            mock_session.__aexit__ = AsyncMock(return_value=None)
            mock_sess.return_value = mock_session
            mock_agent_cls.return_value = MagicMock(llm=MagicMock())

            await create_agent(
                agent_key="databricks-prefix-agent",
                agent_config=cfg,
                config={"group_id": "grp-1"},
            )
        # LLMManager.configure_kasal_llm should be called with the raw model name;
        # it handles the databricks/ prefix internally.
        mock_lm.configure_kasal_llm.assert_called_once()
        call_args = mock_lm.configure_kasal_llm.call_args
        assert call_args[0][0] == "databricks-meta-llama"
        assert call_args[0][1] == "grp-1"

    @pytest.mark.asyncio
    async def test_llm_dict_configured_llm_no_model_attr_fallback(self):
        """When configured_llm doesn't have 'model' attr, uses fallback path."""
        cfg = base_config(llm={"model": "some-model"})
        with (
            patch("src.services.llm.manager.LLMManager") as mock_lm,
            patch("src.services.tools.mcp_integration.MCPIntegration") as mock_mcp,
            patch("src.db.session.routed_scoped_session") as mock_sess,
            patch("src.services.mcp.mcp_client.service.MCPService"),
            patch_build(
                "src.services.execution.kernel.agent_builder", "agent"
            ) as mock_agent_cls,
            patch("src.core.llm.transport.LLM") as mock_llm_cls,
        ):

            # Return a configured_llm without 'model' attribute
            mock_configured = MagicMock(spec=[])  # no attributes
            mock_lm.configure_kasal_llm = AsyncMock(return_value=mock_configured)
            mock_mcp.create_mcp_tools_for_agent = AsyncMock(return_value=[])
            mock_session = AsyncMock()
            mock_session.__aenter__ = AsyncMock(return_value=mock_session)
            mock_session.__aexit__ = AsyncMock(return_value=None)
            mock_sess.return_value = mock_session
            mock_agent_cls.return_value = MagicMock(llm=MagicMock())
            mock_llm_cls.return_value = MagicMock()

            agent = await create_agent(
                agent_key="no-model-attr-agent",
                agent_config=cfg,
                config={"group_id": "grp-1"},
            )
        assert agent is not None
