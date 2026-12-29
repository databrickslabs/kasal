"""Date awareness across date formats and alongside other agent parameters."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.agent_builder.agent_adapter import create_agent
from tests.unit.helpers.harness_double import patch_build


class TestCreateAgentDateFormatVariations:
    """Test various date_format string variations."""

    @pytest.fixture
    def base_agent_config(self):
        """Base agent configuration."""
        return {
            "role": "Test Agent",
            "goal": "Test agent goal",
            "backstory": "Test agent backstory",
        }

    @pytest.fixture
    def mock_tools(self):
        """Mock tools list."""
        return []

    @pytest.fixture
    def mock_config(self):
        """Mock global config."""
        return {"group_id": "test-group-123"}

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "date_format,description",
        [
            ("%Y-%m-%d", "ISO format"),
            ("%m/%d/%Y", "US format"),
            ("%d/%m/%Y", "European format"),
            ("%B %d, %Y", "Long month name format"),
            ("%Y-%m-%d %H:%M:%S", "ISO with time"),
            ("%A, %B %d, %Y", "Full weekday and month"),
            ("%Y%m%d", "Compact date format"),
        ],
    )
    async def test_various_date_formats(
        self, base_agent_config, mock_tools, mock_config, date_format, description
    ):
        """Test that various date_format strings are passed correctly."""
        agent_key = "test_agent"
        agent_config = {**base_agent_config, "date_format": date_format}

        with (
            patch_build(
                "src.services.execution.kernel.agent_builder", "agent"
            ) as mock_agent_class,
            patch("src.services.llm.manager.LLMManager") as mock_llm_manager,
            patch("src.db.session.routed_scoped_session") as mock_session_factory,
        ):

            mock_agent_instance = MagicMock()
            mock_agent_class.return_value = mock_agent_instance

            mock_llm = MagicMock()
            mock_llm.model = "gpt-4o"
            mock_llm_manager.configure_kasal_llm = AsyncMock(return_value=mock_llm)

            mock_session = AsyncMock()
            mock_session.__aenter__ = AsyncMock(return_value=mock_session)
            mock_session.__aexit__ = AsyncMock(return_value=None)
            mock_session_factory.return_value = mock_session

            with (
                patch("src.services.mcp.mcp_client.service.MCPService"),
                patch(
                    "src.services.tools.mcp_integration.MCPIntegration"
                ) as mock_mcp_integration,
            ):
                mock_mcp_integration.create_mcp_tools_for_agent = AsyncMock(
                    return_value=[]
                )

                await create_agent(
                    agent_key=agent_key,
                    agent_config=agent_config,
                    tools=mock_tools,
                    config=mock_config,
                )

                call_kwargs = mock_agent_class.call_args[1]
                assert (
                    call_kwargs["date_format"] == date_format
                ), f"Failed for {description}"

    @pytest.mark.asyncio
    async def test_date_format_empty_string_passed(
        self, base_agent_config, mock_tools, mock_config
    ):
        """Test that empty string date_format is passed (non-None value)."""
        agent_key = "test_agent"
        # Empty string is a non-None value, so it should be passed
        agent_config = {**base_agent_config, "date_format": ""}

        with (
            patch_build(
                "src.services.execution.kernel.agent_builder", "agent"
            ) as mock_agent_class,
            patch("src.services.llm.manager.LLMManager") as mock_llm_manager,
            patch("src.db.session.routed_scoped_session") as mock_session_factory,
        ):

            mock_agent_instance = MagicMock()
            mock_agent_class.return_value = mock_agent_instance

            mock_llm = MagicMock()
            mock_llm.model = "gpt-4o"
            mock_llm_manager.configure_kasal_llm = AsyncMock(return_value=mock_llm)

            mock_session = AsyncMock()
            mock_session.__aenter__ = AsyncMock(return_value=mock_session)
            mock_session.__aexit__ = AsyncMock(return_value=None)
            mock_session_factory.return_value = mock_session

            with (
                patch("src.services.mcp.mcp_client.service.MCPService"),
                patch(
                    "src.services.tools.mcp_integration.MCPIntegration"
                ) as mock_mcp_integration,
            ):
                mock_mcp_integration.create_mcp_tools_for_agent = AsyncMock(
                    return_value=[]
                )

                await create_agent(
                    agent_key=agent_key,
                    agent_config=agent_config,
                    tools=mock_tools,
                    config=mock_config,
                )

                # Empty string is technically a valid value (non-None)
                # The code checks `agent_config[param] is not None`
                # Empty string passes this check
                call_kwargs = mock_agent_class.call_args[1]
                # Note: Empty string is falsy but not None, so it should be passed
                # Based on: `if param in agent_config and agent_config[param] is not None:`
                # Empty string "" is not None, so it should be included
                assert "date_format" in call_kwargs
                assert call_kwargs["date_format"] == ""


class TestCreateAgentDateAwarenessWithOtherParams:
    """Test date awareness parameters alongside other additional parameters."""

    @pytest.fixture
    def base_agent_config(self):
        """Base agent configuration."""
        return {
            "role": "Test Agent",
            "goal": "Test agent goal",
            "backstory": "Test agent backstory",
        }

    @pytest.fixture
    def mock_config(self):
        """Mock global config."""
        return {"group_id": "test-group-123"}

    @pytest.mark.asyncio
    async def test_date_params_with_reasoning_params(
        self, base_agent_config, mock_config
    ):
        """Test inject_date/date_format work alongside reasoning params."""
        agent_key = "test_agent"
        agent_config = {
            **base_agent_config,
            "inject_date": True,
            "date_format": "%Y-%m-%d",
            "reasoning": True,
            "max_reasoning_attempts": 5,
        }

        with (
            patch_build(
                "src.services.execution.kernel.agent_builder", "agent"
            ) as mock_agent_class,
            patch("src.services.llm.manager.LLMManager") as mock_llm_manager,
            patch("src.db.session.routed_scoped_session") as mock_session_factory,
        ):

            mock_agent_instance = MagicMock()
            mock_agent_class.return_value = mock_agent_instance

            mock_llm = MagicMock()
            mock_llm.model = "gpt-4o"
            mock_llm_manager.configure_kasal_llm = AsyncMock(return_value=mock_llm)

            mock_session = AsyncMock()
            mock_session.__aenter__ = AsyncMock(return_value=mock_session)
            mock_session.__aexit__ = AsyncMock(return_value=None)
            mock_session_factory.return_value = mock_session

            with (
                patch("src.services.mcp.mcp_client.service.MCPService"),
                patch(
                    "src.services.tools.mcp_integration.MCPIntegration"
                ) as mock_mcp_integration,
            ):
                mock_mcp_integration.create_mcp_tools_for_agent = AsyncMock(
                    return_value=[]
                )

                await create_agent(
                    agent_key=agent_key,
                    agent_config=agent_config,
                    tools=[],
                    config=mock_config,
                )

                call_kwargs = mock_agent_class.call_args[1]
                # Date awareness params
                assert call_kwargs["inject_date"] is True
                assert call_kwargs["date_format"] == "%Y-%m-%d"
                # Reasoning is the model's native reasoning budget on the agent's
                # LLM — no Agent kwargs at all (the CrewAI planner is gone).
                assert "reasoning" not in call_kwargs
                assert "max_reasoning_attempts" not in call_kwargs
                assert "planning_config" not in call_kwargs

    @pytest.mark.asyncio
    async def test_date_params_with_iteration_params(
        self, base_agent_config, mock_config
    ):
        """Test inject_date/date_format work alongside max_iter and max_rpm."""
        agent_key = "test_agent"
        agent_config = {
            **base_agent_config,
            "inject_date": True,
            "date_format": "%m/%d/%Y",
            "max_iter": 10,
            "max_rpm": 20,
        }

        with (
            patch_build(
                "src.services.execution.kernel.agent_builder", "agent"
            ) as mock_agent_class,
            patch("src.services.llm.manager.LLMManager") as mock_llm_manager,
            patch("src.db.session.routed_scoped_session") as mock_session_factory,
        ):

            mock_agent_instance = MagicMock()
            mock_agent_class.return_value = mock_agent_instance

            mock_llm = MagicMock()
            mock_llm.model = "gpt-4o"
            mock_llm_manager.configure_kasal_llm = AsyncMock(return_value=mock_llm)

            mock_session = AsyncMock()
            mock_session.__aenter__ = AsyncMock(return_value=mock_session)
            mock_session.__aexit__ = AsyncMock(return_value=None)
            mock_session_factory.return_value = mock_session

            with (
                patch("src.services.mcp.mcp_client.service.MCPService"),
                patch(
                    "src.services.tools.mcp_integration.MCPIntegration"
                ) as mock_mcp_integration,
            ):
                mock_mcp_integration.create_mcp_tools_for_agent = AsyncMock(
                    return_value=[]
                )

                await create_agent(
                    agent_key=agent_key,
                    agent_config=agent_config,
                    tools=[],
                    config=mock_config,
                )

                call_kwargs = mock_agent_class.call_args[1]
                # Date awareness params
                assert call_kwargs["inject_date"] is True
                assert call_kwargs["date_format"] == "%m/%d/%Y"
                # Iteration params
                assert call_kwargs["max_iter"] == 10
                assert call_kwargs["max_rpm"] == 20

    @pytest.mark.asyncio
    async def test_all_additional_params_together(self, base_agent_config, mock_config):
        """Test all additional_params including date awareness work together."""
        agent_key = "test_agent"
        agent_config = {
            **base_agent_config,
            # All params from additional_params list
            "max_iter": 5,
            "max_rpm": 15,
            "memory": True,
            "code_execution_mode": "safe",
            "max_context_window_size": 4096,
            "max_tokens": 2048,
            "reasoning": True,
            "max_reasoning_attempts": 3,
            "inject_date": True,
            "date_format": "%Y-%m-%d %H:%M",
        }

        with (
            patch_build(
                "src.services.execution.kernel.agent_builder", "agent"
            ) as mock_agent_class,
            patch("src.services.llm.manager.LLMManager") as mock_llm_manager,
            patch("src.db.session.routed_scoped_session") as mock_session_factory,
        ):

            mock_agent_instance = MagicMock()
            mock_agent_class.return_value = mock_agent_instance

            mock_llm = MagicMock()
            mock_llm.model = "gpt-4o"
            mock_llm_manager.configure_kasal_llm = AsyncMock(return_value=mock_llm)

            mock_session = AsyncMock()
            mock_session.__aenter__ = AsyncMock(return_value=mock_session)
            mock_session.__aexit__ = AsyncMock(return_value=None)
            mock_session_factory.return_value = mock_session

            with (
                patch("src.services.mcp.mcp_client.service.MCPService"),
                patch(
                    "src.services.tools.mcp_integration.MCPIntegration"
                ) as mock_mcp_integration,
            ):
                mock_mcp_integration.create_mcp_tools_for_agent = AsyncMock(
                    return_value=[]
                )

                await create_agent(
                    agent_key=agent_key,
                    agent_config=agent_config,
                    tools=[],
                    config=mock_config,
                )

                call_kwargs = mock_agent_class.call_args[1]
                # Verify all additional params are present
                assert call_kwargs["max_iter"] == 5
                assert call_kwargs["max_rpm"] == 15
                # 'memory' is intentionally NOT passed to Agent (configured at the
                # crew level to avoid a per-agent OpenAI-default Memory overriding it).
                assert "memory" not in call_kwargs
                assert call_kwargs["code_execution_mode"] == "safe"
                assert call_kwargs["max_context_window_size"] == 4096
                assert call_kwargs["max_tokens"] == 2048
                # Reasoning is the model's native reasoning budget on the agent's
                # LLM — no Agent kwargs at all (the CrewAI planner is gone).
                assert "reasoning" not in call_kwargs
                assert "max_reasoning_attempts" not in call_kwargs
                assert "planning_config" not in call_kwargs
                assert call_kwargs["inject_date"] is True
                assert call_kwargs["date_format"] == "%Y-%m-%d %H:%M"
