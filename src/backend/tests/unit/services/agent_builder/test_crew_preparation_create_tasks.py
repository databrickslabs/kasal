"""CrewPreparation._create_tasks: agents, context references, process, parallel join."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.agent_builder.crew_preparation import CrewPreparation
from tests.unit.helpers.harness_double import patch_build
from tests.unit.services.agent_builder.crew_preparation_config import (
    sample_crew_config,
)


@pytest.fixture
def crew_preparation():
    """CrewPreparation over the shared two-agent, two-task configuration."""
    tool_service = MagicMock()
    tool_service.get_tool = AsyncMock()
    tool_factory = MagicMock()
    tool_factory.create_tool = AsyncMock()
    return CrewPreparation(sample_crew_config(), tool_service, tool_factory)


class TestCreateTasks:
    """Building every task, then wiring context and the parallel join."""

    @pytest.mark.asyncio
    async def test_create_tasks_success(self, crew_preparation):
        """Test successful task creation."""
        # Setup agents first
        crew_preparation.agents = {"researcher": MagicMock(), "writer": MagicMock()}

        mock_task1 = MagicMock()
        mock_task1.async_execution = (
            False  # Explicitly set to avoid MagicMock truthy behavior
        )
        mock_task2 = MagicMock()
        mock_task2.async_execution = True  # Match config (write_task has async=True)

        with patch(
            "src.services.agent_builder.task_adapter.create_task",
            side_effect=[mock_task1, mock_task2],
        ):
            result = await crew_preparation._create_tasks()

            # Only 1 async task, so no completion task added
            assert result is True
            assert len(crew_preparation.tasks) == 2
            assert crew_preparation.tasks[0] == mock_task1
            assert crew_preparation.tasks[1] == mock_task2

    @pytest.mark.asyncio
    async def test_create_tasks_with_context_resolution(self, crew_preparation):
        """Test task creation with context resolution."""
        # Setup agents first
        crew_preparation.agents = {"researcher": MagicMock(), "writer": MagicMock()}

        mock_task1 = MagicMock()
        mock_task1.async_execution = (
            False  # Explicitly set to avoid MagicMock truthy behavior
        )
        mock_task2 = MagicMock()
        mock_task2.async_execution = True  # Match config (write_task has async=True)
        mock_task2.context = None  # Initialize context

        with patch(
            "src.services.agent_builder.task_adapter.create_task",
            side_effect=[mock_task1, mock_task2],
        ):
            result = await crew_preparation._create_tasks()

            assert result is True
            # Context is set then cleared for async tasks to enable parallel execution
            # (but since only 1 async task, context is set and not cleared)
            assert mock_task2.context == [mock_task1]

    @pytest.mark.asyncio
    async def test_create_tasks_agent_fallback(self, crew_preparation):
        """Test task creation with agent fallback."""
        # Setup one agent
        crew_preparation.agents = {"researcher": MagicMock()}

        # Modify config to have task with invalid agent
        crew_preparation.config["tasks"] = [
            {
                "id": "test_task",
                "name": "test_task",
                "description": "Test task",
                "agent": "nonexistent_agent",
                "expected_output": "Test output",
            }
        ]

        mock_task = MagicMock()

        with patch(
            "src.services.agent_builder.task_adapter.create_task",
            return_value=mock_task,
        ):
            result = await crew_preparation._create_tasks()
            assert result is True

    @pytest.mark.asyncio
    async def test_create_tasks_no_agents_available(self, crew_preparation):
        """Test task creation when no agents are available."""
        crew_preparation.agents = {}

        result = await crew_preparation._create_tasks()
        assert result is False

    @pytest.mark.asyncio
    async def test_create_tasks_async_execution_parallel(self, crew_preparation):
        """Test parallel execution setup for multiple async tasks.

        CrewAI validates: "The crew must end with at most one asynchronous task"
        Solution: Keep ALL async tasks as async (they run in parallel), add a minimal
        completion task with context=[all_async_tasks] to satisfy CrewAI validation.

        IMPORTANT: Async tasks must NOT have context set to run truly in parallel.
        """
        crew_preparation.agents = {"researcher": MagicMock(), "writer": MagicMock()}

        # Parallelism is a CREW-level decision now — the per-task async_execution
        # toggle is gone from the task form, and a stored value is ignored, so
        # the crew's process is what makes these two run together.
        crew_preparation.config["crew"] = {
            **(crew_preparation.config.get("crew") or {}),
            "process": "parallel",
        }
        crew_preparation.config["tasks"] = [
            {
                "id": "task1",
                "name": "task1",
                "description": "First task",
                "agent": "researcher",
                "expected_output": "Output 1",
            },
            {
                "id": "task2",
                "name": "task2",
                "description": "Second task",
                "agent": "writer",
                "expected_output": "Output 2",
            },
        ]

        mock_task1 = MagicMock()
        mock_task1.async_execution = True
        mock_task1.context = None
        mock_task1.description = "First task"
        mock_task1.agent = MagicMock()

        mock_task2 = MagicMock()
        mock_task2.async_execution = True
        mock_task2.context = None
        mock_task2.description = "Second task"
        mock_task2.agent = MagicMock()

        with patch(
            "src.services.agent_builder.task_adapter.create_task",
            side_effect=[mock_task1, mock_task2],
        ) as mock_create:
            # Patch crewai.Task since the code does 'from crewai import Task as CrewAITask'
            with patch_build(
                "src.services.agent_builder.crew_preparation", "task"
            ) as mock_task_class:
                mock_completion_task = MagicMock()
                mock_task_class.return_value = mock_completion_task

                result = await crew_preparation._create_tasks()

                assert result is True

                # Both tasks should be created with async_execution=True
                first_call_config = mock_create.call_args_list[0][1]["task_config"]
                assert first_call_config["async_execution"] is True

                second_call_config = mock_create.call_args_list[1][1]["task_config"]
                assert second_call_config["async_execution"] is True

                # Both async tasks remain async (for parallel execution)
                assert mock_task1.async_execution is True
                assert mock_task2.async_execution is True

                # A completion task should be added (3 tasks total)
                assert len(crew_preparation.tasks) == 3
                assert crew_preparation.tasks[2] == mock_completion_task

    @pytest.mark.asyncio
    async def test_create_tasks_exception_handling(self, crew_preparation):
        """Test task creation handles exceptions."""
        crew_preparation.agents = {"researcher": MagicMock()}

        with (
            patch(
                "src.services.agent_builder.task_adapter.create_task",
                side_effect=Exception("Test error"),
            ),
            patch(
                "src.services.agent_builder.crew_preparation.handle_crew_error"
            ) as mock_handle_error,
        ):

            result = await crew_preparation._create_tasks()
            assert result is False
            mock_handle_error.assert_called_once()

    @pytest.mark.asyncio
    async def test_create_tasks_string_context(self, crew_preparation):
        """Test task creation with string context."""
        crew_preparation.agents = {"researcher": MagicMock(), "writer": MagicMock()}

        # Modify config to have string context
        crew_preparation.config["tasks"] = [
            {
                "id": "research_task",
                "name": "research_task",
                "description": "Research AI trends",
                "agent": "researcher",
                "expected_output": "Research report",
            },
            {
                "id": "write_task",
                "name": "write_task",
                "description": "Write blog post",
                "agent": "writer",
                "expected_output": "Blog post",
                "context": "research_task",  # String context
            },
        ]

        mock_task1 = MagicMock()
        mock_task1.async_execution = (
            False  # Explicitly set to avoid MagicMock truthy behavior
        )
        mock_task2 = MagicMock()
        mock_task2.async_execution = (
            False  # Explicitly set to avoid MagicMock truthy behavior
        )
        mock_task2.context = None

        with patch(
            "src.services.agent_builder.task_adapter.create_task",
            side_effect=[mock_task1, mock_task2],
        ):
            result = await crew_preparation._create_tasks()

            assert result is True
            assert mock_task2.context == [mock_task1]

    @pytest.mark.asyncio
    async def test_create_tasks_dict_context_with_task_ids(self, crew_preparation):
        """Test task creation with dict context containing task_ids."""
        crew_preparation.agents = {"researcher": MagicMock(), "writer": MagicMock()}

        # Modify config to have dict context with task_ids
        crew_preparation.config["tasks"] = [
            {
                "id": "research_task",
                "name": "research_task",
                "description": "Research AI trends",
                "agent": "researcher",
                "expected_output": "Research report",
            },
            {
                "id": "write_task",
                "name": "write_task",
                "description": "Write blog post",
                "agent": "writer",
                "expected_output": "Blog post",
                "context": {
                    "task_ids": ["research_task"]
                },  # Dict context with task_ids
            },
        ]

        mock_task1 = MagicMock()
        mock_task1.async_execution = (
            False  # Explicitly set to avoid MagicMock truthy behavior
        )
        mock_task2 = MagicMock()
        mock_task2.async_execution = (
            False  # Explicitly set to avoid MagicMock truthy behavior
        )
        mock_task2.context = None

        with patch(
            "src.services.agent_builder.task_adapter.create_task",
            side_effect=[mock_task1, mock_task2],
        ):
            result = await crew_preparation._create_tasks()

            assert result is True
            assert mock_task2.context == [mock_task1]

    @pytest.mark.asyncio
    async def test_create_tasks_context_refs_with_task_prefix(self, crew_preparation):
        """Test that context refs with 'task_' prefix resolve to raw-ID keys."""
        crew_preparation.agents = {"researcher": MagicMock(), "writer": MagicMock()}

        # Frontend sends context as ["task_<uuid>"] but task_dict keys are raw UUIDs
        crew_preparation.config["tasks"] = [
            {
                "id": "abc-123",
                "name": "research_task",
                "description": "Research AI trends",
                "agent": "researcher",
                "expected_output": "Research report",
            },
            {
                "id": "def-456",
                "name": "write_task",
                "description": "Write blog post",
                "agent": "writer",
                "expected_output": "Blog post",
                "context": ["task_abc-123"],  # Frontend-style prefixed reference
            },
        ]

        mock_task1 = MagicMock()
        mock_task1.async_execution = False
        mock_task2 = MagicMock()
        mock_task2.async_execution = False
        mock_task2.context = None

        with patch(
            "src.services.agent_builder.task_adapter.create_task",
            side_effect=[mock_task1, mock_task2],
        ):
            result = await crew_preparation._create_tasks()

            assert result is True
            assert mock_task2.context == [mock_task1]

    @pytest.mark.asyncio
    async def test_create_tasks_context_refs_task_prefix_unresolvable(
        self, crew_preparation
    ):
        """Test that context refs with 'task_' prefix still warn when stripped ID is missing."""
        crew_preparation.agents = {"researcher": MagicMock(), "writer": MagicMock()}

        crew_preparation.config["tasks"] = [
            {
                "id": "abc-123",
                "name": "research_task",
                "description": "Research AI trends",
                "agent": "researcher",
                "expected_output": "Research report",
            },
            {
                "id": "def-456",
                "name": "write_task",
                "description": "Write blog post",
                "agent": "writer",
                "expected_output": "Blog post",
                "context": ["task_nonexistent-id"],  # task_ prefix but ID doesn't exist
            },
        ]

        mock_task1 = MagicMock()
        mock_task1.async_execution = False
        mock_task2 = MagicMock()
        mock_task2.async_execution = False

        with (
            patch(
                "src.services.agent_builder.task_adapter.create_task",
                side_effect=[mock_task1, mock_task2],
            ),
            patch("src.services.agent_builder.crew_preparation.logger") as mock_logger,
        ):

            result = await crew_preparation._create_tasks()

            assert result is True
            # Per-ref warning for the unresolvable prefixed reference
            mock_logger.warning.assert_any_call(
                "Could not resolve context reference '%s' for task %s",
                "task_nonexistent-id",
                "def-456",
            )
            # Overall warning since no context tasks could be resolved
            mock_logger.warning.assert_any_call(
                "No context tasks could be resolved for task %s", "def-456"
            )

    @pytest.mark.asyncio
    async def test_create_tasks_context_refs_mixed_resolution(self, crew_preparation):
        """Test mixed context refs: one resolves via prefix stripping, one fails."""
        crew_preparation.agents = {
            "researcher": MagicMock(),
            "analyst": MagicMock(),
            "writer": MagicMock(),
        }

        crew_preparation.config["tasks"] = [
            {
                "id": "aaa-111",
                "name": "research_task",
                "description": "Research",
                "agent": "researcher",
                "expected_output": "Report",
            },
            {
                "id": "bbb-222",
                "name": "analysis_task",
                "description": "Analyze",
                "agent": "analyst",
                "expected_output": "Analysis",
            },
            {
                "id": "ccc-333",
                "name": "write_task",
                "description": "Write",
                "agent": "writer",
                "expected_output": "Document",
                # One valid prefixed ref, one invalid prefixed ref
                "context": ["task_aaa-111", "task_does-not-exist"],
            },
        ]

        mock_task1 = MagicMock()
        mock_task1.async_execution = False
        mock_task2 = MagicMock()
        mock_task2.async_execution = False
        mock_task3 = MagicMock()
        mock_task3.async_execution = False
        mock_task3.context = None

        with (
            patch(
                "src.services.agent_builder.task_adapter.create_task",
                side_effect=[mock_task1, mock_task2, mock_task3],
            ),
            patch("src.services.agent_builder.crew_preparation.logger") as mock_logger,
        ):

            result = await crew_preparation._create_tasks()

            assert result is True
            # The valid ref resolves; context should contain only mock_task1
            assert mock_task3.context == [mock_task1]
            # Warning logged for the unresolvable ref
            mock_logger.warning.assert_any_call(
                "Could not resolve context reference '%s' for task %s",
                "task_does-not-exist",
                "ccc-333",
            )

    @pytest.mark.asyncio
    async def test_create_tasks_unresolvable_context_references(self, crew_preparation):
        """Test task creation when context references can't be resolved."""
        crew_preparation.agents = {"researcher": MagicMock(), "writer": MagicMock()}

        crew_preparation.config["tasks"] = [
            {
                "id": "research_task",
                "name": "research_task",
                "description": "Research AI trends",
                "agent": "researcher",
                "expected_output": "Research report",
                "context": [],  # Empty context (no warning expected)
            },
            {
                "id": "write_task",
                "name": "write_task",
                "description": "Write report",
                "agent": "writer",
                "expected_output": "Written report",
                "context": ["nonexistent1", "nonexistent2"],  # All invalid references
            },
        ]

        mock_task1 = MagicMock()
        mock_task1.async_execution = (
            False  # Explicitly set to avoid MagicMock truthy behavior
        )
        mock_task2 = MagicMock()
        mock_task2.async_execution = (
            False  # Explicitly set to avoid MagicMock truthy behavior
        )

        with (
            patch(
                "src.services.agent_builder.task_adapter.create_task",
                side_effect=[mock_task1, mock_task2],
            ),
            patch("src.services.agent_builder.crew_preparation.logger") as mock_logger,
        ):

            result = await crew_preparation._create_tasks()

            assert result is True
            # Check that warning was logged for no resolvable context tasks
            mock_logger.warning.assert_any_call(
                "No context tasks could be resolved for task %s", "write_task"
            )
