"""A create_agent runner with its heavy dependencies patched, and a base agent config."""

from unittest.mock import AsyncMock, MagicMock, patch

from src.services.agent_builder.agent_adapter import create_agent
from tests.unit.helpers.harness_double import patch_build


def base_config(**overrides):
    cfg = {
        "role": "Analyst",
        "goal": "Analyse data",
        "backstory": "An experienced analyst",
        "llm": "databricks-claude-3-5-sonnet",
        "group_id": "grp-1",
    }
    cfg.update(overrides)
    return cfg


async def make_agent(agent_config=None, config=None, **kwargs):
    """Helper that patches the heavy dependencies and calls create_agent."""
    if agent_config is None:
        agent_config = base_config()
    if config is None:
        config = {"group_id": "grp-1"}

    with (
        patch("src.services.llm.manager.LLMManager") as mock_lm,
        patch("src.services.tools.mcp_integration.MCPIntegration") as mock_mcp,
        patch("src.db.session.routed_scoped_session") as mock_sess,
        patch("src.services.mcp.mcp_client.service.MCPService"),
        patch_build(
            "src.services.execution.kernel.agent_builder", "agent"
        ) as mock_agent_cls,
    ):

        mock_llm_instance = MagicMock()
        mock_llm_instance.model = agent_config.get("llm", "gpt-4o")
        mock_lm.configure_kasal_llm = AsyncMock(return_value=mock_llm_instance)

        mock_mcp.create_mcp_tools_for_agent = AsyncMock(return_value=[])

        mock_session = AsyncMock()
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=None)
        mock_sess.return_value = mock_session

        mock_agent_instance = MagicMock()
        mock_agent_instance.llm = mock_llm_instance
        mock_agent_cls.return_value = mock_agent_instance

        agent = await create_agent(
            agent_key="test_agent", agent_config=agent_config, config=config, **kwargs
        )
        return agent, mock_agent_cls, mock_lm
