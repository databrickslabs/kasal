"""FlowProcessorManager.process_starting_points: missing ids, lookups, crew grouping and async tasks."""

import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from tests.unit.helpers.harness_double import patch_build


class TestProcessStartingPoints:
    """Tests for process_starting_points method."""

    @pytest.fixture
    def mock_repositories(self):
        """Create mock repositories."""
        return {
            "task": AsyncMock(),
            "agent": AsyncMock(),
            "crew": AsyncMock(),
        }

    @pytest.mark.asyncio
    async def test_process_starting_points_no_task_repo(self):
        """Test process_starting_points returns empty when no task repo."""
        from src.services.flow_builder.modules.flow_processors import (
            FlowProcessorManager,
        )

        flow_config = {"startingPoints": [{"taskId": "task-1", "crewId": "crew-1"}]}
        all_tasks = {}

        result = await FlowProcessorManager.process_starting_points(
            flow_config, all_tasks, None
        )

        assert result == []

    @pytest.mark.asyncio
    async def test_process_starting_points_missing_task_id(self, mock_repositories):
        """Test process_starting_points skips entries without task_id."""
        from src.services.flow_builder.modules.flow_processors import (
            FlowProcessorManager,
        )

        flow_config = {"startingPoints": [{"crewId": "crew-1"}]}  # Missing taskId
        all_tasks = {}

        result = await FlowProcessorManager.process_starting_points(
            flow_config, all_tasks, mock_repositories
        )

        assert result == []

    @pytest.mark.asyncio
    async def test_process_starting_points_missing_crew_id(self, mock_repositories):
        """Test process_starting_points skips entries without crew_id."""
        from src.services.flow_builder.modules.flow_processors import (
            FlowProcessorManager,
        )

        flow_config = {"startingPoints": [{"taskId": "task-1"}]}  # Missing crewId
        all_tasks = {}

        result = await FlowProcessorManager.process_starting_points(
            flow_config, all_tasks, mock_repositories
        )

        assert result == []

    @pytest.mark.asyncio
    async def test_process_starting_points_crew_not_found(self, mock_repositories):
        """Test process_starting_points handles crew not found."""
        from src.services.flow_builder.modules.flow_processors import (
            FlowProcessorManager,
        )

        flow_config = {"startingPoints": [{"taskId": "task-1", "crewId": "crew-1"}]}
        all_tasks = {}

        mock_repositories["crew"].get = AsyncMock(return_value=None)

        result = await FlowProcessorManager.process_starting_points(
            flow_config, all_tasks, mock_repositories
        )

        assert result == []

    @pytest.mark.asyncio
    async def test_process_starting_points_task_not_found(self, mock_repositories):
        """Test process_starting_points handles task not found."""
        from src.services.flow_builder.modules.flow_processors import (
            FlowProcessorManager,
        )

        task_id = str(uuid.uuid4())
        crew_id = str(uuid.uuid4())

        flow_config = {"startingPoints": [{"taskId": task_id, "crewId": crew_id}]}
        all_tasks = {}

        mock_crew = MagicMock()
        mock_crew.name = "Test Crew"
        mock_crew.nodes = []
        mock_crew.edges = []
        mock_repositories["crew"].get = AsyncMock(return_value=mock_crew)
        mock_repositories["task"].get = AsyncMock(return_value=None)

        result = await FlowProcessorManager.process_starting_points(
            flow_config, all_tasks, mock_repositories
        )

        assert result == []

    @pytest.mark.asyncio
    async def test_process_starting_points_success(self, mock_repositories):
        """Test process_starting_points successfully processes starting points."""
        from src.services.flow_builder.modules.flow_processors import (
            FlowProcessorManager,
        )

        task_id = str(uuid.uuid4())
        crew_id = str(uuid.uuid4())
        agent_id = str(uuid.uuid4())

        flow_config = {
            "startingPoints": [{"taskId": task_id, "crewId": crew_id}],
            "nodes": [
                {
                    "data": {
                        "crewId": crew_id,
                        "mcpAssignments": {task_id: ["postgres"]},
                        "toolAssignments": {task_id: ["4"]},
                    }
                }
            ],
        }
        all_tasks = {}

        # Create mock crew with nodes and edges
        mock_crew = MagicMock()
        mock_crew.name = "Test Crew"
        mock_crew.nodes = [
            {"id": f"taskNode-{task_id}", "type": "taskNode"},
            {"id": f"agentNode-{agent_id}", "type": "agentNode"},
        ]
        mock_crew.edges = [
            {"source": f"agentNode-{agent_id}", "target": f"taskNode-{task_id}"},
        ]
        mock_crew.tool_configs = {}

        mock_task = MagicMock()
        mock_task.agent_id = agent_id
        mock_task.async_execution = False
        mock_task.tool_configs = {}

        mock_agent = MagicMock()
        mock_agent.role = "Test Agent"

        mock_repositories["crew"].get = AsyncMock(return_value=mock_crew)
        mock_repositories["task"].get = AsyncMock(return_value=mock_task)
        mock_repositories["agent"].get = AsyncMock(return_value=mock_agent)

        # Mock the AgentConfig and TaskConfig at their source modules (imports happen inside functions)
        with (
            patch(
                "src.services.flow_builder.modules.agent_adapter.AgentConfig"
            ) as mock_agent_config,
            patch(
                "src.services.flow_builder.modules.task_adapter.TaskConfig"
            ) as mock_task_config,
        ):
            mock_agent_obj = MagicMock()
            mock_agent_obj.role = "Test Agent"
            mock_agent_config.configure_agent_and_tools = AsyncMock(
                return_value=mock_agent_obj
            )

            mock_task_obj = MagicMock()
            mock_task_obj.agent = mock_agent_obj
            mock_task_config.configure_task = AsyncMock(return_value=mock_task_obj)

            result = await FlowProcessorManager.process_starting_points(
                flow_config, all_tasks, mock_repositories
            )

            assembled = mock_agent_config.configure_agent_and_tools.call_args.kwargs
            assert assembled["crew_tool_configs"] == {
                "MCP_SERVERS": {"servers": ["postgres"]}
            }
            assert assembled["additional_tool_ids"] == ["4"]
            assert mock_task.tool_configs == {}
            assert mock_crew.tool_configs == {}
            assert len(result) == 1
            assert result[0][0] == "starting_point_0"

    @pytest.mark.asyncio
    async def test_process_starting_points_groups_by_crew(self, mock_repositories):
        """Test process_starting_points groups tasks by crew_id."""
        from src.services.flow_builder.modules.flow_processors import (
            FlowProcessorManager,
        )

        task_id_1 = str(uuid.uuid4())
        task_id_2 = str(uuid.uuid4())
        crew_id = str(uuid.uuid4())
        agent_id = str(uuid.uuid4())

        flow_config = {
            "startingPoints": [
                {"taskId": task_id_1, "crewId": crew_id},
                {"taskId": task_id_2, "crewId": crew_id},  # Same crew
            ]
        }
        all_tasks = {}

        mock_crew = MagicMock()
        mock_crew.name = "Test Crew"
        mock_crew.nodes = [
            {"id": f"taskNode-{task_id_1}", "type": "taskNode"},
            {"id": f"taskNode-{task_id_2}", "type": "taskNode"},
            {"id": f"agentNode-{agent_id}", "type": "agentNode"},
        ]
        mock_crew.edges = [
            {"source": f"agentNode-{agent_id}", "target": f"taskNode-{task_id_1}"},
            {"source": f"agentNode-{agent_id}", "target": f"taskNode-{task_id_2}"},
        ]
        mock_crew.tool_configs = {}

        mock_task = MagicMock()
        mock_task.agent_id = agent_id
        mock_task.async_execution = False
        mock_task.tool_configs = {}

        mock_agent = MagicMock()
        mock_agent.role = "Test Agent"

        mock_repositories["crew"].get = AsyncMock(return_value=mock_crew)
        mock_repositories["task"].get = AsyncMock(return_value=mock_task)
        mock_repositories["agent"].get = AsyncMock(return_value=mock_agent)

        with (
            patch(
                "src.services.flow_builder.modules.agent_adapter.AgentConfig"
            ) as mock_agent_config,
            patch(
                "src.services.flow_builder.modules.task_adapter.TaskConfig"
            ) as mock_task_config,
            patch_build(
                "src.services.flow_builder.modules.flow_processing.starting_points",
                "task",
            ) as mock_crewai_task,
        ):
            mock_agent_obj = MagicMock()
            mock_agent_config.configure_agent_and_tools = AsyncMock(
                return_value=mock_agent_obj
            )

            mock_task_obj = MagicMock()
            mock_task_obj.agent = mock_agent_obj
            mock_task_config.configure_task = AsyncMock(return_value=mock_task_obj)

            # Mock crewai.Task to return a MagicMock instead of trying pydantic validation
            mock_crewai_task.return_value = MagicMock()

            result = await FlowProcessorManager.process_starting_points(
                flow_config, all_tasks, mock_repositories
            )

            # Should be grouped into 1 crew
            assert len(result) == 1
            # Should have 3 tasks in the crew (2 original + 1 auto-completion task for parallel execution)
            assert len(result[0][1]) == 3

    @pytest.mark.asyncio
    async def test_process_starting_points_with_async_tasks(self, mock_repositories):
        """Test process_starting_points handles async tasks correctly."""
        from src.services.flow_builder.modules.flow_processors import (
            FlowProcessorManager,
        )

        task_id_1 = str(uuid.uuid4())
        task_id_2 = str(uuid.uuid4())
        crew_id = str(uuid.uuid4())
        agent_id = str(uuid.uuid4())

        flow_config = {
            "startingPoints": [
                {"taskId": task_id_1, "crewId": crew_id},
                {"taskId": task_id_2, "crewId": crew_id},
            ]
        }
        all_tasks = {}

        mock_crew = MagicMock()
        mock_crew.name = "Test Crew"
        mock_crew.nodes = [
            {"id": f"taskNode-{task_id_1}", "type": "taskNode"},
            {"id": f"taskNode-{task_id_2}", "type": "taskNode"},
            {"id": f"agentNode-{agent_id}", "type": "agentNode"},
        ]
        mock_crew.edges = [
            {"source": f"agentNode-{agent_id}", "target": f"taskNode-{task_id_1}"},
            {"source": f"agentNode-{agent_id}", "target": f"taskNode-{task_id_2}"},
        ]
        mock_crew.tool_configs = {}

        # Create async tasks
        mock_task = MagicMock()
        mock_task.agent_id = agent_id
        mock_task.async_execution = True  # Async execution
        mock_task.tool_configs = {}

        mock_agent = MagicMock()
        mock_agent.role = "Test Agent"

        mock_repositories["crew"].get = AsyncMock(return_value=mock_crew)
        mock_repositories["task"].get = AsyncMock(return_value=mock_task)
        mock_repositories["agent"].get = AsyncMock(return_value=mock_agent)

        with (
            patch(
                "src.services.flow_builder.modules.agent_adapter.AgentConfig"
            ) as mock_agent_config,
            patch(
                "src.services.flow_builder.modules.task_adapter.TaskConfig"
            ) as mock_task_config,
            patch_build(
                "src.services.flow_builder.modules.flow_processing.starting_points",
                "task",
            ) as mock_crewai_task,
        ):
            mock_agent_obj = MagicMock()
            mock_agent_config.configure_agent_and_tools = AsyncMock(
                return_value=mock_agent_obj
            )

            mock_task_obj = MagicMock()
            mock_task_obj.agent = mock_agent_obj
            mock_task_obj.async_execution = True
            mock_task_config.configure_task = AsyncMock(return_value=mock_task_obj)

            mock_completion_task = MagicMock()
            mock_crewai_task.return_value = mock_completion_task

            result = await FlowProcessorManager.process_starting_points(
                flow_config, all_tasks, mock_repositories
            )

            assert len(result) == 1
