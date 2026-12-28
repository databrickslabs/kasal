"""CrewPreparation: prepare(), execute(), config validation and output processing."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.agent_builder.crew_preparation import (
    CrewPreparation,
    handle_crew_error,
    process_crew_output,
    validate_crew_config,
)

from .support import CrewPreparationCase


class TestCrewPreparationLifecycle(CrewPreparationCase):
    """CrewPreparation: construction, prepare() and execute()."""

    def test_init(self, sample_config, mock_tool_service, mock_tool_factory):
        """Test CrewPreparation initialization."""
        prep = CrewPreparation(sample_config, mock_tool_service, mock_tool_factory)

        assert prep.config == sample_config
        assert prep.tool_service == mock_tool_service
        assert prep.tool_factory == mock_tool_factory
        assert prep.agents == {}
        assert prep.tasks == []
        assert prep.crew is None

    @pytest.mark.asyncio
    async def test_prepare_success(self, crew_preparation):
        """Test successful crew preparation."""
        with (
            patch(
                "src.services.agent_builder.crew_preparation.validate_crew_config",
                return_value=True,
            ),
            patch.object(crew_preparation, "_create_agents", return_value=True),
            patch.object(crew_preparation, "_create_tasks", return_value=True),
            patch.object(crew_preparation, "_create_crew", return_value=True),
        ):

            result = await crew_preparation.prepare()
            assert result is True

    @pytest.mark.asyncio
    async def test_prepare_invalid_config(self, crew_preparation):
        """Test preparation with invalid configuration."""
        with patch(
            "src.services.agent_builder.crew_preparation.validate_crew_config",
            return_value=False,
        ):
            result = await crew_preparation.prepare()
            assert result is False

    @pytest.mark.asyncio
    async def test_prepare_agent_creation_failure(self, crew_preparation):
        """Test preparation when agent creation fails."""
        with (
            patch(
                "src.services.agent_builder.crew_preparation.validate_crew_config",
                return_value=True,
            ),
            patch.object(crew_preparation, "_create_agents", return_value=False),
        ):

            result = await crew_preparation.prepare()
            assert result is False

    @pytest.mark.asyncio
    async def test_prepare_task_creation_failure(self, crew_preparation):
        """Test preparation when task creation fails."""
        with (
            patch(
                "src.services.agent_builder.crew_preparation.validate_crew_config",
                return_value=True,
            ),
            patch.object(crew_preparation, "_create_agents", return_value=True),
            patch.object(crew_preparation, "_create_tasks", return_value=False),
        ):

            result = await crew_preparation.prepare()
            assert result is False

    @pytest.mark.asyncio
    async def test_prepare_crew_creation_failure(self, crew_preparation):
        """Test preparation when crew creation fails."""
        with (
            patch(
                "src.services.agent_builder.crew_preparation.validate_crew_config",
                return_value=True,
            ),
            patch.object(crew_preparation, "_create_agents", return_value=True),
            patch.object(crew_preparation, "_create_tasks", return_value=True),
            patch.object(crew_preparation, "_create_crew", return_value=False),
        ):

            result = await crew_preparation.prepare()
            assert result is False

    @pytest.mark.asyncio
    async def test_prepare_exception_handling(self, crew_preparation):
        """Test preparation handles exceptions properly."""
        with (
            patch(
                "src.services.agent_builder.crew_preparation.validate_crew_config",
                side_effect=Exception("Test error"),
            ),
            patch(
                "src.services.agent_builder.crew_preparation.handle_crew_error"
            ) as mock_handle_error,
        ):

            result = await crew_preparation.prepare()
            assert result is False
            mock_handle_error.assert_called_once()

    @pytest.mark.asyncio
    async def test_execute_success(self, crew_preparation):
        """Test successful crew execution."""
        mock_crew = MagicMock()
        # crew_preparation.py now calls await self.crew.kickoff_async()
        mock_crew.kickoff_async = AsyncMock(return_value="execution result")
        crew_preparation.crew = mock_crew

        mock_processed_output = {"result": "processed"}

        with (
            patch(
                "src.services.agent_builder.crew_preparation.process_crew_output",
                return_value=mock_processed_output,
            ),
            patch(
                "src.services.agent_builder.crew_preparation.is_data_missing",
                return_value=False,
            ),
        ):

            result = await crew_preparation.execute()

            assert result == mock_processed_output

    @pytest.mark.asyncio
    async def test_execute_without_crew(self, crew_preparation):
        """Test execution when crew is not prepared."""
        crew_preparation.crew = None

        result = await crew_preparation.execute()
        assert result == {"error": "Crew not prepared"}

    @pytest.mark.asyncio
    async def test_execute_with_missing_data_warning(self, crew_preparation):
        """Test execution with missing data warning."""
        mock_crew = MagicMock()
        # crew_preparation.py now calls await self.crew.kickoff_async()
        mock_crew.kickoff_async = AsyncMock(return_value="execution result")
        crew_preparation.crew = mock_crew

        mock_processed_output = {"result": "processed"}

        with (
            patch(
                "src.services.agent_builder.crew_preparation.process_crew_output",
                return_value=mock_processed_output,
            ),
            patch(
                "src.services.agent_builder.crew_preparation.is_data_missing",
                return_value=True,
            ),
            patch("src.services.agent_builder.crew_preparation.logger") as mock_logger,
        ):

            result = await crew_preparation.execute()

            assert result == mock_processed_output
            mock_logger.warning.assert_called_with(
                "Crew execution completed but data may be missing"
            )

    @pytest.mark.asyncio
    async def test_execute_exception_handling(self, crew_preparation):
        """Test execution handles exceptions."""
        mock_crew = MagicMock()
        # crew_preparation.py now calls await self.crew.kickoff_async()
        mock_crew.kickoff_async = AsyncMock(side_effect=Exception("Execution error"))
        crew_preparation.crew = mock_crew

        with patch(
            "src.services.agent_builder.crew_preparation.handle_crew_error"
        ) as mock_handle_error:
            result = await crew_preparation.execute()

            assert result == {"error": "Execution error"}
            mock_handle_error.assert_called_once()


class TestCrewPreparationHelperFunctions:
    """Test suite for helper functions in crew_preparation module."""

    def test_validate_crew_config_success(self):
        """Test successful config validation."""
        config = {"agents": [{"name": "agent1"}], "tasks": [{"name": "task1"}]}

        with patch("src.services.agent_builder.crew_preparation.logger"):
            result = validate_crew_config(config)
            assert result is True

    def test_validate_crew_config_missing_agents(self):
        """Test config validation with missing agents."""
        config = {"tasks": [{"name": "task1"}]}

        with patch("src.services.agent_builder.crew_preparation.logger") as mock_logger:
            result = validate_crew_config(config)
            assert result is False
            mock_logger.error.assert_called_with(
                "Missing or empty required section: agents"
            )

    def test_validate_crew_config_missing_tasks(self):
        """Test config validation with missing tasks."""
        config = {"agents": [{"name": "agent1"}]}

        with patch("src.services.agent_builder.crew_preparation.logger") as mock_logger:
            result = validate_crew_config(config)
            assert result is False
            mock_logger.error.assert_called_with(
                "Missing or empty required section: tasks"
            )

    def test_validate_crew_config_empty_agents(self):
        """Test config validation with empty agents list."""
        config = {"agents": [], "tasks": [{"name": "task1"}]}

        with patch("src.services.agent_builder.crew_preparation.logger") as mock_logger:
            result = validate_crew_config(config)
            assert result is False
            mock_logger.error.assert_called_with(
                "Missing or empty required section: agents"
            )

    def test_validate_crew_config_empty_tasks(self):
        """Test config validation with empty tasks list."""
        config = {"agents": [{"name": "agent1"}], "tasks": []}

        with patch("src.services.agent_builder.crew_preparation.logger") as mock_logger:
            result = validate_crew_config(config)
            assert result is False
            mock_logger.error.assert_called_with(
                "Missing or empty required section: tasks"
            )

    def test_handle_crew_error(self):
        """Test error handling function."""
        test_exception = ValueError("Test error")
        test_message = "Test operation failed"

        with patch("src.services.agent_builder.crew_preparation.logger") as mock_logger:
            handle_crew_error(test_exception, test_message)

            mock_logger.error.assert_called_once_with(
                "Test operation failed: Test error", exc_info=True
            )


class TestProcessCrewOutput:
    """Test suite for process_crew_output function."""

    @pytest.mark.asyncio
    async def test_process_crew_output_dict_input(self):
        """Test processing dict input."""
        result = {"key": "value"}
        output = await process_crew_output(result)
        assert output == result

    @pytest.mark.asyncio
    async def test_process_crew_output_object_with_raw(self):
        """Test processing object with raw attribute."""
        mock_result = MagicMock()
        mock_result.raw = "raw content"

        output = await process_crew_output(mock_result)
        expected = {"result": "raw content", "type": "crew_result"}
        assert output == expected

    @pytest.mark.asyncio
    async def test_process_crew_output_string_input(self):
        """Test processing string input."""
        result = "test string"
        output = await process_crew_output(result)
        expected = {"result": "test string", "type": "processed"}
        assert output == expected

    @pytest.mark.asyncio
    async def test_process_crew_output_exception_handling(self):
        """Test exception handling in process_crew_output."""
        # Mock the entire process_crew_output function to test exception handling
        from unittest.mock import patch

        with patch("src.services.agent_builder.crew_preparation.logger") as mock_logger:
            # Test actual exception handling by calling with a mock that will cause an exception in str()
            class FailingObject:
                def __str__(self):
                    raise Exception("Conversion error")

                def __getattribute__(self, name):
                    if name == "raw":
                        raise Exception("raw access error")
                    return super().__getattribute__(name)

            output = await process_crew_output(FailingObject())

            assert "error" in output
            assert "Failed to process output" in output["error"]
            mock_logger.error.assert_called_once()
