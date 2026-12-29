"""create_agent injecting the current date into the agent when date awareness is on."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.agent_builder.agent_adapter import create_agent
from tests.unit.helpers.harness_double import patch_build


class TestCreateAgentDateAwareness:
    """Test suite for inject_date and date_format parameters in create_agent function."""

    @pytest.fixture
    def base_agent_config(self):
        """Base agent configuration without date awareness settings."""
        return {
            "role": "Test Agent",
            "goal": "Test agent goal",
            "backstory": "Test agent backstory",
            "verbose": True,
            "allow_delegation": False,
        }

    @pytest.fixture
    def mock_tools(self):
        """Mock tools list."""
        tool1 = MagicMock()
        tool1.name = "tool1"
        return [tool1]

    @pytest.fixture
    def mock_config(self):
        """Mock global config with required group_id."""
        return {"api_keys": {"openai": "test_key"}, "group_id": "test-group-123"}

    @pytest.mark.asyncio
    async def test_inject_date_true_passed_to_agent(
        self, base_agent_config, mock_tools, mock_config
    ):
        """Test that inject_date=True is passed to the Agent when provided."""
        agent_key = "test_agent"
        agent_config = {**base_agent_config, "inject_date": True}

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

            # Mock async session for MCP integration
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

                # Verify Agent was called with inject_date=True
                mock_agent_class.assert_called_once()
                call_kwargs = mock_agent_class.call_args[1]
                assert "inject_date" in call_kwargs
                assert call_kwargs["inject_date"] is True

    @pytest.mark.asyncio
    async def test_inject_date_false_passed_to_agent(
        self, base_agent_config, mock_tools, mock_config
    ):
        """Test that inject_date=False is passed to the Agent when explicitly set."""
        agent_key = "test_agent"
        agent_config = {**base_agent_config, "inject_date": False}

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

                # Verify Agent was called with inject_date=False
                mock_agent_class.assert_called_once()
                call_kwargs = mock_agent_class.call_args[1]
                assert "inject_date" in call_kwargs
                assert call_kwargs["inject_date"] is False

    @pytest.mark.asyncio
    async def test_date_format_passed_to_agent(
        self, base_agent_config, mock_tools, mock_config
    ):
        """Test that date_format is passed to the Agent when provided."""
        agent_key = "test_agent"
        date_format = "%Y-%m-%d"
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

                # Verify Agent was called with date_format
                mock_agent_class.assert_called_once()
                call_kwargs = mock_agent_class.call_args[1]
                assert "date_format" in call_kwargs
                assert call_kwargs["date_format"] == date_format

    @pytest.mark.asyncio
    async def test_inject_date_none_not_passed_to_agent(
        self, base_agent_config, mock_tools, mock_config
    ):
        """Test that inject_date is NOT passed to the Agent when it's None."""
        agent_key = "test_agent"
        agent_config = {**base_agent_config, "inject_date": None}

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

                # Verify Agent was called WITHOUT inject_date
                mock_agent_class.assert_called_once()
                call_kwargs = mock_agent_class.call_args[1]
                assert "inject_date" not in call_kwargs

    @pytest.mark.asyncio
    async def test_date_format_none_not_passed_to_agent(
        self, base_agent_config, mock_tools, mock_config
    ):
        """Test that date_format is NOT passed to the Agent when it's None."""
        agent_key = "test_agent"
        agent_config = {**base_agent_config, "date_format": None}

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

                # Verify Agent was called WITHOUT date_format
                mock_agent_class.assert_called_once()
                call_kwargs = mock_agent_class.call_args[1]
                assert "date_format" not in call_kwargs

    @pytest.mark.asyncio
    async def test_inject_date_not_in_config_not_passed_to_agent(
        self, base_agent_config, mock_tools, mock_config
    ):
        """Test that inject_date is NOT passed when not present in agent_config."""
        agent_key = "test_agent"
        # base_agent_config does not include inject_date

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
                    agent_config=base_agent_config,
                    tools=mock_tools,
                    config=mock_config,
                )

                # Verify Agent was called WITHOUT inject_date
                mock_agent_class.assert_called_once()
                call_kwargs = mock_agent_class.call_args[1]
                assert "inject_date" not in call_kwargs

    @pytest.mark.asyncio
    async def test_date_format_not_in_config_not_passed_to_agent(
        self, base_agent_config, mock_tools, mock_config
    ):
        """Test that date_format is NOT passed when not present in agent_config."""
        agent_key = "test_agent"
        # base_agent_config does not include date_format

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
                    agent_config=base_agent_config,
                    tools=mock_tools,
                    config=mock_config,
                )

                # Verify Agent was called WITHOUT date_format
                mock_agent_class.assert_called_once()
                call_kwargs = mock_agent_class.call_args[1]
                assert "date_format" not in call_kwargs

    @pytest.mark.asyncio
    async def test_both_inject_date_and_date_format_passed_together(
        self, base_agent_config, mock_tools, mock_config
    ):
        """Test that both inject_date and date_format are passed when both provided."""
        agent_key = "test_agent"
        date_format = "%B %d, %Y"
        agent_config = {
            **base_agent_config,
            "inject_date": True,
            "date_format": date_format,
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
                    tools=mock_tools,
                    config=mock_config,
                )

                # Verify Agent was called with both parameters
                mock_agent_class.assert_called_once()
                call_kwargs = mock_agent_class.call_args[1]
                assert "inject_date" in call_kwargs
                assert call_kwargs["inject_date"] is True
                assert "date_format" in call_kwargs
                assert call_kwargs["date_format"] == date_format

    @pytest.mark.asyncio
    async def test_agent_created_successfully_with_date_awareness(
        self, base_agent_config, mock_tools, mock_config
    ):
        """Test that agent is created successfully with date awareness parameters."""
        agent_key = "test_agent"
        agent_config = {
            **base_agent_config,
            "inject_date": True,
            "date_format": "%Y-%m-%d %H:%M:%S",
        }

        with (
            patch_build(
                "src.services.execution.kernel.agent_builder", "agent"
            ) as mock_agent_class,
            patch("src.services.llm.manager.LLMManager") as mock_llm_manager,
            patch("src.db.session.routed_scoped_session") as mock_session_factory,
        ):

            mock_agent_instance = MagicMock()
            mock_agent_instance.role = agent_config["role"]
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

                result = await create_agent(
                    agent_key=agent_key,
                    agent_config=agent_config,
                    tools=mock_tools,
                    config=mock_config,
                )

                # Verify agent was created and returned
                assert result == mock_agent_instance
                mock_agent_class.assert_called_once()
