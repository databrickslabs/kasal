"""CrewPreparation._create_crew: the arguments the crew is built with."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from tests.unit.helpers.harness_double import patch_build

from .support import CrewPreparationCase


class TestCreateCrewKwargs(CrewPreparationCase):
    """CrewPreparation._create_crew: the arguments the crew is built with."""

    @pytest.mark.asyncio
    async def test_create_crew_basic_success(self, crew_preparation):
        """Test basic crew creation success."""
        # Setup agents and tasks
        crew_preparation.agents = {"agent1": MagicMock()}
        crew_preparation.tasks = [MagicMock()]

        mock_crew = MagicMock()

        with (
            patch_build(
                "src.services.agent_builder.crew_preparation",
                "crew",
                return_value=mock_crew,
            ),
            patch(
                "src.services.memory.run.crew_memory.CrewMemoryService.fetch_memory_backend_config",
                new_callable=AsyncMock,
                return_value=None,
            ),
        ):

            result = await crew_preparation._create_crew()

            assert result is True
            assert crew_preparation.crew == mock_crew

    @pytest.mark.asyncio
    async def test_create_crew_never_forwards_planning(self, crew_preparation):
        """The CrewAI-style planner was removed: a legacy crew config carrying
        planning / planning_llm must NOT reach Crew(...) and must not resolve a
        planner LLM. Reasoning is also not a Crew parameter (it is the model's
        native reasoning budget on each agent's own LLM).
        """
        crew_preparation.agents = {"agent1": MagicMock()}
        crew_preparation.tasks = [MagicMock()]
        crew_preparation.config["crew"]["planning"] = True
        crew_preparation.config["crew"]["planning_llm"] = "gpt-3.5-turbo"
        crew_preparation.config["group_id"] = "test_group_123"

        mock_crew = MagicMock()
        mock_manager_llm = MagicMock()

        with (
            patch_build(
                "src.services.agent_builder.crew_preparation",
                "crew",
                return_value=mock_crew,
            ) as mock_crew_class,
            patch(
                "src.services.llm.manager.LLMManager.configure_kasal_llm"
            ) as mock_configure_llm,
            patch(
                "src.services.settings.api_keys.ApiKeysService.get_provider_api_key",
                return_value=None,
            ),
            patch(
                "src.services.memory.run.crew_memory.CrewMemoryService.fetch_memory_backend_config",
                new_callable=AsyncMock,
                return_value=None,
            ),
        ):

            mock_configure_llm.return_value = mock_manager_llm

            result = await crew_preparation._create_crew()

            assert result is True

            call_kwargs = mock_crew_class.call_args[1]
            assert "planning" not in call_kwargs
            assert "planning_llm" not in call_kwargs
            assert "reasoning" not in call_kwargs
            assert "reasoning_llm" not in call_kwargs
            # No planner model was resolved for the legacy planning_llm.
            assert all(
                c.args[0] != "gpt-3.5-turbo"
                for c in mock_configure_llm.call_args_list
                if c.args
            )

    @pytest.mark.asyncio
    async def test_create_crew_with_max_rpm(self, crew_preparation):
        """Test crew creation with max RPM setting."""
        crew_preparation.agents = {"agent1": MagicMock()}
        crew_preparation.tasks = [MagicMock()]
        crew_preparation.config["max_rpm"] = 15

        mock_crew = MagicMock()

        with (
            patch_build(
                "src.services.agent_builder.crew_preparation",
                "crew",
                return_value=mock_crew,
            ) as mock_crew_class,
            patch(
                "src.services.memory.run.crew_memory.CrewMemoryService.fetch_memory_backend_config",
                new_callable=AsyncMock,
                return_value=None,
            ),
        ):

            result = await crew_preparation._create_crew()

            assert result is True
            call_kwargs = mock_crew_class.call_args[1]
            assert call_kwargs["max_rpm"] == 15

    @pytest.mark.asyncio
    async def test_create_crew_exception_handling(self, crew_preparation):
        """Test crew creation handles exceptions."""
        crew_preparation.agents = {"agent1": MagicMock()}
        crew_preparation.tasks = [MagicMock()]

        with (
            patch_build(
                "src.services.agent_builder.crew_preparation",
                "crew",
                side_effect=Exception("Test error"),
            ),
            patch(
                "src.services.agent_builder.crew_preparation.handle_crew_error"
            ) as mock_handle_error,
            patch(
                "src.services.memory.run.crew_memory.CrewMemoryService.fetch_memory_backend_config",
                new_callable=AsyncMock,
                return_value=None,
            ),
        ):

            result = await crew_preparation._create_crew()
            assert result is False
            mock_handle_error.assert_called_once()

    @pytest.mark.asyncio
    async def test_create_crew_with_embedder_config_in_agents(self, crew_preparation):
        """Test crew creation finds embedder config in agent configuration."""
        crew_preparation.agents = {"agent1": MagicMock()}
        crew_preparation.tasks = [MagicMock()]

        # Add embedder config to agent
        crew_preparation.config["agents"] = [
            {
                "name": "agent1",
                "embedder_config": {
                    "provider": "openai",
                    "config": {"model": "text-embedding-ada-002"},
                },
            }
        ]

        mock_crew = MagicMock()

        with (
            patch_build(
                "src.services.agent_builder.crew_preparation",
                "crew",
                return_value=mock_crew,
            ),
            patch(
                "src.services.settings.api_keys.ApiKeysService.get_provider_api_key",
                return_value="test-key",
            ),
            patch("src.services.agent_builder.crew_preparation.logger"),
            patch(
                "src.services.memory.run.crew_memory.CrewMemoryService.fetch_memory_backend_config",
                new_callable=AsyncMock,
                return_value=None,
            ),
        ):

            result = await crew_preparation._create_crew()

            assert result is True

    @pytest.mark.asyncio
    async def test_create_crew_reasoning_is_agent_level_not_crew(
        self, crew_preparation
    ):
        """Test that reasoning config is NOT passed to Crew (it's an Agent-level parameter).

        In CrewAI, 'reasoning' is an Agent-level parameter, NOT a Crew parameter.
        When reasoning is set in crew config, it should be propagated to agents,
        not passed to the Crew constructor.
        """
        crew_preparation.agents = {"agent1": MagicMock()}
        crew_preparation.tasks = [MagicMock()]
        crew_preparation.config["crew"]["reasoning"] = True
        crew_preparation.config["crew"][
            "memory"
        ] = False  # Disable memory to avoid DB calls

        mock_crew = MagicMock()

        with (
            patch_build(
                "src.services.agent_builder.crew_preparation",
                "crew",
                return_value=mock_crew,
            ) as mock_crew_class,
            patch(
                "src.services.settings.api_keys.ApiKeysService.get_provider_api_key",
                return_value=None,
            ),
            patch(
                "src.services.memory.run.crew_memory.CrewMemoryService.fetch_memory_backend_config",
                new_callable=AsyncMock,
                return_value=None,
            ),
        ):

            result = await crew_preparation._create_crew()

            assert result is True

            # Verify crew was created WITHOUT reasoning in kwargs
            # (reasoning is an Agent-level param, not Crew-level)
            call_kwargs = mock_crew_class.call_args[1]
            assert "reasoning" not in call_kwargs
            assert "reasoning_llm" not in call_kwargs

    @pytest.mark.asyncio
    async def test_create_crew_hierarchical_minimal_kwargs_preserves_manager_llm(
        self, crew_preparation
    ):
        """Test that minimal_kwargs fallback preserves manager_llm for hierarchical process."""
        crew_preparation.agents = {"agent1": MagicMock()}
        crew_preparation.tasks = [MagicMock()]
        crew_preparation.config["crew"]["process"] = "hierarchical"
        crew_preparation.config["group_id"] = "test_group_123"

        mock_manager_llm = MagicMock()
        mock_crew = MagicMock()

        # Simulate TypeError on first Crew() call, success on minimal_kwargs
        call_count = 0

        def crew_side_effect(**kwargs):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                # First call fails with TypeError (unsupported kwarg)
                raise TypeError("unexpected keyword argument 'unsupported_param'")
            # Second call (minimal_kwargs) succeeds
            return mock_crew

        with (
            patch_build(
                "src.services.agent_builder.crew_preparation",
                "crew",
                side_effect=crew_side_effect,
            ) as mock_crew_class,
            patch(
                "src.services.execution.config.manager_config_builder.LLMManager.configure_kasal_llm",
                return_value=mock_manager_llm,
            ),
            patch(
                "src.services.settings.api_keys.ApiKeysService.get_provider_api_key",
                return_value=None,
            ),
            patch(
                "src.services.memory.run.crew_memory.CrewMemoryService.fetch_memory_backend_config",
                new_callable=AsyncMock,
                return_value=None,
            ),
        ):

            result = await crew_preparation._create_crew()

            assert result is True
            assert crew_preparation.crew == mock_crew

            # Verify Crew was called twice: first with full kwargs, then with minimal_kwargs
            assert mock_crew_class.call_count == 2

            # Verify the second call (minimal_kwargs) included manager_llm
            second_call_kwargs = mock_crew_class.call_args_list[1][1]
            assert "manager_llm" in second_call_kwargs
            assert second_call_kwargs["manager_llm"] == mock_manager_llm

    @pytest.mark.asyncio
    async def test_create_crew_hierarchical_minimal_kwargs_preserves_manager_agent(
        self, crew_preparation
    ):
        """Test that minimal_kwargs fallback preserves manager_agent for hierarchical process."""
        crew_preparation.agents = {"agent1": MagicMock()}
        crew_preparation.tasks = [MagicMock()]
        crew_preparation.config["crew"]["process"] = "hierarchical"
        crew_preparation.config["crew"]["manager_agent"] = {
            "role": "Manager",
            "goal": "Manage team",
            "backstory": "Experienced",
        }
        crew_preparation.config["group_id"] = "test_group_123"

        mock_manager_agent = MagicMock()
        mock_crew = MagicMock()

        # Simulate TypeError on first Crew() call, success on minimal_kwargs
        call_count = 0

        def crew_side_effect(**kwargs):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                # First call fails with TypeError (unsupported kwarg)
                raise TypeError("unexpected keyword argument 'unsupported_param'")
            # Second call (minimal_kwargs) succeeds
            return mock_crew

        # Mock create_agent to accept all parameters passed by manager_config_builder
        async def mock_create_agent_func(**kwargs):
            return mock_manager_agent

        with (
            patch_build(
                "src.services.agent_builder.crew_preparation",
                "crew",
                side_effect=crew_side_effect,
            ) as mock_crew_class,
            patch(
                "src.services.execution.config.manager_config_builder.create_agent",
                side_effect=mock_create_agent_func,
            ),
            patch(
                "src.services.settings.api_keys.ApiKeysService.get_provider_api_key",
                return_value=None,
            ),
            patch(
                "src.services.memory.run.crew_memory.CrewMemoryService.fetch_memory_backend_config",
                new_callable=AsyncMock,
                return_value=None,
            ),
        ):

            result = await crew_preparation._create_crew()

            assert result is True
            assert crew_preparation.crew == mock_crew

            # Verify Crew was called twice: first with full kwargs, then with minimal_kwargs
            assert mock_crew_class.call_count == 2

            # Verify the second call (minimal_kwargs) included manager_agent
            second_call_kwargs = mock_crew_class.call_args_list[1][1]
            assert "manager_agent" in second_call_kwargs
            assert second_call_kwargs["manager_agent"] == mock_manager_agent
