"""Crew config validation, error handling and output processing; CrewPreparation init, cleanup and execute."""

import os
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.agent_builder.crew_preparation import (
    CrewPreparation,
    handle_crew_error,
    process_crew_output,
    validate_crew_config,
)


class TestValidateCrewConfig:
    def test_valid_config(self):
        config = {"agents": [{"role": "R"}], "tasks": [{"description": "T"}]}
        assert validate_crew_config(config) is True

    def test_missing_agents(self):
        config = {"tasks": [{"description": "T"}]}
        assert validate_crew_config(config) is False

    def test_empty_agents(self):
        config = {"agents": [], "tasks": [{"description": "T"}]}
        assert validate_crew_config(config) is False

    def test_missing_tasks(self):
        config = {"agents": [{"role": "R"}]}
        assert validate_crew_config(config) is False

    def test_empty_tasks(self):
        config = {"agents": [{"role": "R"}], "tasks": []}
        assert validate_crew_config(config) is False


class TestHandleCrewError:
    def test_does_not_raise(self):
        e = ValueError("test error")
        handle_crew_error(e, "Test error message")  # Should not raise


class TestProcessCrewOutput:
    @pytest.mark.asyncio
    async def test_dict_result(self):
        result = {"key": "value"}
        output = await process_crew_output(result)
        assert output == result

    @pytest.mark.asyncio
    async def test_result_with_raw_attr(self):
        result = MagicMock()
        result.raw = "raw output text"
        output = await process_crew_output(result)
        assert output == {"result": "raw output text", "type": "crew_result"}

    @pytest.mark.asyncio
    async def test_result_non_dict_non_raw(self):
        result = "plain string"
        output = await process_crew_output(result)
        assert output == {"result": "plain string", "type": "processed"}

    @pytest.mark.asyncio
    async def test_result_none(self):
        output = await process_crew_output(None)
        assert "result" in output


class TestCrewPreparationInit:
    def test_init_basic(self):
        config = {"agents": [], "tasks": []}
        cp = CrewPreparation(config=config)
        assert cp.config is config
        assert cp.agents == {}
        assert cp.tasks == []
        assert cp.crew is None

    def test_init_with_memory_backend(self):
        config = {
            "agents": [],
            "tasks": [],
            "memory_backend_config": {"backend_type": "chromadb"},
        }
        cp = CrewPreparation(config=config)
        assert cp.config is config

    def test_init_with_tool_service(self):
        config = {"agents": [], "tasks": []}
        mock_svc = MagicMock()
        cp = CrewPreparation(config=config, tool_service=mock_svc)
        assert cp.tool_service is mock_svc

    def test_init_with_user_token(self):
        config = {"agents": [], "tasks": []}
        cp = CrewPreparation(config=config, user_token="token-xyz")
        assert cp.user_token == "token-xyz"


class TestCrewPreparationCleanup:
    def test_cleanup_restores_original_storage_dir(self):
        config = {"agents": [], "tasks": []}
        cp = CrewPreparation(config=config)
        cp._original_storage_dir = "/original/path"
        os.environ.pop("CREWAI_STORAGE_DIR", None)

        cp.cleanup()
        assert os.environ.get("CREWAI_STORAGE_DIR") == "/original/path"

    def test_cleanup_removes_env_var_when_no_original(self):
        config = {"agents": [], "tasks": []}
        cp = CrewPreparation(config=config)
        cp._original_storage_dir = None
        os.environ["CREWAI_STORAGE_DIR"] = "/some/path"

        cp.cleanup()
        assert "CREWAI_STORAGE_DIR" not in os.environ

    def test_cleanup_no_original_storage_dir_attr(self):
        config = {"agents": [], "tasks": []}
        cp = CrewPreparation(config=config)
        # _original_storage_dir not set — should be a no-op
        cp.cleanup()  # Should not raise


class TestCrewPreparationExecute:
    @pytest.mark.asyncio
    async def test_execute_without_crew_returns_error(self):
        config = {"agents": [], "tasks": []}
        cp = CrewPreparation(config=config)
        cp.crew = None

        result = await cp.execute()
        assert "error" in result

    @pytest.mark.asyncio
    async def test_execute_with_crew_returns_output(self):
        config = {"agents": [], "tasks": []}
        cp = CrewPreparation(config=config)
        mock_crew = MagicMock()
        mock_result = {"result": "crew output", "type": "processed"}
        mock_crew.kickoff_async = AsyncMock(
            return_value=mock_result
        )  # CrewAI 1.14.5 uses async kickoff
        cp.crew = mock_crew

        with (
            patch(
                "src.services.agent_builder.crew_preparation.process_crew_output",
                new_callable=AsyncMock,
            ) as mock_process,
            patch(
                "src.services.agent_builder.crew_preparation.is_data_missing",
                return_value=False,
            ),
        ):
            mock_process.return_value = mock_result
            result = await cp.execute()

        assert result == mock_result

    @pytest.mark.asyncio
    async def test_execute_data_missing_logs_warning(self):
        config = {"agents": [], "tasks": []}
        cp = CrewPreparation(config=config)
        mock_crew = MagicMock()
        mock_crew.kickoff = AsyncMock(return_value={"result": "output"})
        cp.crew = mock_crew

        with (
            patch(
                "src.services.agent_builder.crew_preparation.process_crew_output",
                new_callable=AsyncMock,
            ) as mock_process,
            patch(
                "src.services.agent_builder.crew_preparation.is_data_missing",
                return_value=True,
            ),
        ):
            mock_process.return_value = {"result": "output"}
            result = await cp.execute()

        assert result is not None

    @pytest.mark.asyncio
    async def test_execute_exception_returns_error(self):
        config = {"agents": [], "tasks": []}
        cp = CrewPreparation(config=config)
        mock_crew = MagicMock()
        mock_crew.kickoff = AsyncMock(side_effect=Exception("execution failed"))
        cp.crew = mock_crew

        result = await cp.execute()
        assert "error" in result
