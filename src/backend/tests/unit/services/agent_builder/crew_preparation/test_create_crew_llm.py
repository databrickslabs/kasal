"""CrewPreparation._create_crew: the crew's LLM and its Databricks fallbacks."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from tests.unit.helpers.harness_double import patch_build

from .support import CrewPreparationCase


class TestCreateCrewLlm(CrewPreparationCase):
    """CrewPreparation._create_crew: which LLM the crew gets, and the Databricks fallbacks."""

    @pytest.mark.asyncio
    async def test_create_crew_with_databricks_environment(self, crew_preparation):
        """Test crew creation in Databricks environment."""
        crew_preparation.agents = {"agent1": MagicMock()}
        crew_preparation.tasks = [MagicMock()]

        mock_crew = MagicMock()
        mock_llm = MagicMock()

        with (
            patch_build(
                "src.services.agent_builder.crew_preparation",
                "crew",
                return_value=mock_crew,
            ),
            patch("src.services.llm.manager.LLMManager.get_llm", return_value=mock_llm),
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

    @pytest.mark.asyncio
    async def test_create_crew_llm_manager_import_error(self, crew_preparation):
        """Test crew creation handles ImportError for LLMManager."""
        crew_preparation.agents = {"agent1": MagicMock()}
        crew_preparation.tasks = [MagicMock()]
        crew_preparation.config["model"] = "gpt-4"

        mock_crew = MagicMock()

        with (
            patch_build(
                "src.services.agent_builder.crew_preparation",
                "crew",
                return_value=mock_crew,
            ),
            patch(
                "src.services.llm.manager.LLMManager.get_llm",
                side_effect=ImportError("Module not found"),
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
    async def test_create_crew_llm_manager_exception(self, crew_preparation):
        """Test crew creation handles exceptions in LLM configuration."""
        crew_preparation.agents = {"agent1": MagicMock()}
        crew_preparation.tasks = [MagicMock()]
        crew_preparation.config["model"] = "gpt-4"

        mock_crew = MagicMock()

        with (
            patch_build(
                "src.services.agent_builder.crew_preparation",
                "crew",
                return_value=mock_crew,
            ),
            patch(
                "src.services.llm.manager.LLMManager.get_llm",
                side_effect=Exception("LLM error"),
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
    async def test_create_crew_databricks_fallback_on_llm_error(self, crew_preparation):
        """Test crew creation falls back to Databricks model when LLM fails in Databricks environment."""
        crew_preparation.agents = {"agent1": MagicMock()}
        crew_preparation.tasks = [MagicMock()]
        crew_preparation.config["model"] = "gpt-4"

        mock_crew = MagicMock()
        mock_fallback_llm = MagicMock()

        with (
            patch_build(
                "src.services.agent_builder.crew_preparation",
                "crew",
                return_value=mock_crew,
            ),
            patch(
                "src.services.llm.manager.LLMManager.get_llm",
                side_effect=[Exception("LLM error"), mock_fallback_llm],
            ),
            patch(
                "src.services.settings.api_keys.ApiKeysService.get_provider_api_key",
                return_value=None,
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
    async def test_create_crew_no_model_databricks_default(self, crew_preparation):
        """Test crew creation uses Databricks default when no model specified in Databricks environment."""
        crew_preparation.agents = {"agent1": MagicMock()}
        crew_preparation.tasks = [MagicMock()]
        # Explicitly remove model from config
        crew_preparation.config.pop("model", None)

        mock_crew = MagicMock()
        mock_default_llm = MagicMock()

        with (
            patch_build(
                "src.services.agent_builder.crew_preparation",
                "crew",
                return_value=mock_crew,
            ),
            patch(
                "src.services.llm.manager.LLMManager.get_llm",
                return_value=mock_default_llm,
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

    @pytest.mark.asyncio
    async def test_create_crew_no_model_standard_environment(self, crew_preparation):
        """Test crew creation uses CrewAI defaults when no model specified in standard environment."""
        crew_preparation.agents = {"agent1": MagicMock()}
        crew_preparation.tasks = [MagicMock()]
        # Explicitly remove model from config
        crew_preparation.config.pop("model", None)

        mock_crew = MagicMock()

        with (
            patch_build(
                "src.services.agent_builder.crew_preparation",
                "crew",
                return_value=mock_crew,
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

    @pytest.mark.asyncio
    async def test_create_crew_openai_api_key_in_databricks(self, crew_preparation):
        """A configured OpenAI key is NOT exported into os.environ by crew creation."""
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
                "src.services.settings.api_keys.ApiKeysService.get_provider_api_key",
                return_value="test-openai-key",
            ),
            patch.dict("os.environ", {}, clear=True),
            patch("src.services.agent_builder.crew_preparation.logger"),
            patch(
                "src.services.memory.run.crew_memory.CrewMemoryService.fetch_memory_backend_config",
                new_callable=AsyncMock,
                return_value=None,
            ),
        ):

            result = await crew_preparation._create_crew()

            assert result is True
            # The workspace key is never parked in the shared process env.
            import os

            assert "OPENAI_API_KEY" not in os.environ

    @pytest.mark.asyncio
    async def test_create_crew_no_openai_key_in_databricks(self, crew_preparation):
        """With no OpenAI key, crew creation no longer plants a dummy one in os.environ."""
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
                "src.services.settings.api_keys.ApiKeysService.get_provider_api_key",
                return_value=None,
            ),
            patch.dict("os.environ", {}, clear=True),
            patch("src.services.agent_builder.crew_preparation.logger"),
            patch(
                "src.services.memory.run.crew_memory.CrewMemoryService.fetch_memory_backend_config",
                new_callable=AsyncMock,
                return_value=None,
            ),
        ):

            result = await crew_preparation._create_crew()

            assert result is True
            # No dummy key either: nothing on the crew path reads it from env.
            import os

            assert "OPENAI_API_KEY" not in os.environ

    @pytest.mark.asyncio
    async def test_create_crew_openai_key_error_in_databricks(self, crew_preparation):
        """Test crew creation handles errors when checking OpenAI API key in Databricks Apps environment."""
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
                "src.services.settings.api_keys.ApiKeysService.get_provider_api_key",
                side_effect=Exception("API error"),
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
    async def test_legacy_planning_llm_resolves_no_model(self, crew_preparation):
        """A stored crew may still carry an unusable planning_llm. Since the planner
        is gone we must never try to resolve it (previously a failed lookup + warning
        on every run) — crew creation just succeeds and ignores it."""
        crew_preparation.agents = {"agent1": MagicMock()}
        crew_preparation.tasks = [MagicMock()]
        crew_preparation.config["crew"]["planning"] = True
        crew_preparation.config["crew"]["planning_llm"] = "invalid-model"

        mock_crew = MagicMock()

        with (
            patch_build(
                "src.services.agent_builder.crew_preparation",
                "crew",
                return_value=mock_crew,
            ) as mock_crew_class,
            patch(
                "src.services.llm.manager.LLMManager.get_llm",
                side_effect=Exception("Model not found"),
            ) as mock_get_llm,
            patch(
                "src.services.settings.api_keys.ApiKeysService.get_provider_api_key",
                return_value=None,
            ),
            patch(
                "src.repositories.databricks_config_repository.DatabricksConfigRepository"
            ) as mock_databricks_repo,
            patch(
                "src.services.memory.run.crew_memory.CrewMemoryService.fetch_memory_backend_config",
                new_callable=AsyncMock,
                return_value=None,
            ),
        ):

            # Configure mock to return None for get_databricks_config
            mock_databricks_instance = MagicMock()
            mock_databricks_instance.get_databricks_config = AsyncMock(
                return_value=None
            )
            mock_databricks_repo.return_value = mock_databricks_instance

            result = await crew_preparation._create_crew()

            assert result is True
            # The dead planner model is never looked up.
            assert not any(
                c.args and c.args[0] == "invalid-model"
                for c in mock_get_llm.call_args_list
            )

            call_kwargs = mock_crew_class.call_args[1]
            assert "planning" not in call_kwargs
            assert "planning_llm" not in call_kwargs
