"""FlowProcessorManager.process_listeners: missing ids, router skipping, crew grouping and AND conditions."""

import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest


class TestProcessListeners:
    """Tests for process_listeners method."""

    @pytest.fixture
    def mock_repositories(self):
        """Create mock repositories."""
        return {
            "task": AsyncMock(),
            "agent": AsyncMock(),
            "crew": AsyncMock(),
        }

    @pytest.mark.asyncio
    async def test_process_listeners_no_task_repo(self):
        """Test process_listeners returns empty when no task repo."""
        from src.services.flow_builder.modules.flow_processors import (
            FlowProcessorManager,
        )

        flow_config = {"listeners": [{"crewId": "crew-1"}]}
        all_tasks = {}

        result = await FlowProcessorManager.process_listeners(
            flow_config, all_tasks, None
        )

        assert result == []

    @pytest.mark.asyncio
    async def test_process_listeners_missing_crew_id(self, mock_repositories):
        """Test process_listeners skips entries without crew_id."""
        from src.services.flow_builder.modules.flow_processors import (
            FlowProcessorManager,
        )

        flow_config = {"listeners": [{"tasks": []}]}  # Missing crewId
        all_tasks = {}

        result = await FlowProcessorManager.process_listeners(
            flow_config, all_tasks, mock_repositories
        )

        assert result == []

    @pytest.mark.asyncio
    async def test_process_listeners_skips_router_type(self, mock_repositories):
        """Test process_listeners skips ROUTER condition type."""
        from src.services.flow_builder.modules.flow_processors import (
            FlowProcessorManager,
        )

        flow_config = {
            "listeners": [{"crewId": "crew-1", "conditionType": "ROUTER", "tasks": []}]
        }
        all_tasks = {}

        result = await FlowProcessorManager.process_listeners(
            flow_config, all_tasks, mock_repositories
        )

        assert result == []

    @pytest.mark.asyncio
    async def test_process_listeners_crew_not_found(self, mock_repositories):
        """Test process_listeners handles crew not found."""
        from src.services.flow_builder.modules.flow_processors import (
            FlowProcessorManager,
        )

        crew_id = str(uuid.uuid4())
        flow_config = {
            "listeners": [
                {
                    "crewId": crew_id,
                    "tasks": [{"id": "task-1"}],
                    "listenToTaskIds": ["task-0"],
                }
            ]
        }
        all_tasks = {}

        mock_repositories["crew"].get = AsyncMock(return_value=None)

        result = await FlowProcessorManager.process_listeners(
            flow_config, all_tasks, mock_repositories
        )

        assert result == []

    @pytest.mark.asyncio
    async def test_process_listeners_no_tasks(self, mock_repositories):
        """Test process_listeners handles no tasks in listener."""
        from src.services.flow_builder.modules.flow_processors import (
            FlowProcessorManager,
        )

        crew_id = str(uuid.uuid4())
        flow_config = {
            "listeners": [
                {"crewId": crew_id, "tasks": [], "listenToTaskIds": ["task-0"]}
            ]
        }
        all_tasks = {}

        result = await FlowProcessorManager.process_listeners(
            flow_config, all_tasks, mock_repositories
        )

        assert result == []

    @pytest.mark.asyncio
    async def test_process_listeners_success(self, mock_repositories):
        """Test process_listeners successfully processes listeners."""
        from src.services.flow_builder.modules.flow_processors import (
            FlowProcessorManager,
        )

        task_id = str(uuid.uuid4())
        crew_id = str(uuid.uuid4())
        agent_id = str(uuid.uuid4())

        flow_config = {
            "listeners": [
                {
                    "crewId": crew_id,
                    "tasks": [{"id": task_id}],
                    "listenToTaskIds": ["start-task"],
                    "conditionType": "NONE",
                }
            ]
        }
        all_tasks = {}

        mock_crew = MagicMock()
        mock_crew.name = "Listener Crew"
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

        with (
            patch(
                "src.services.flow_builder.modules.agent_adapter.AgentConfig"
            ) as mock_agent_config,
            patch(
                "src.services.flow_builder.modules.task_adapter.TaskConfig"
            ) as mock_task_config,
        ):
            mock_agent_obj = MagicMock()
            mock_agent_config.configure_agent_and_tools = AsyncMock(
                return_value=mock_agent_obj
            )

            mock_task_obj = MagicMock()
            mock_task_obj.agent = mock_agent_obj
            mock_task_config.configure_task = AsyncMock(return_value=mock_task_obj)

            result = await FlowProcessorManager.process_listeners(
                flow_config, all_tasks, mock_repositories
            )

            assert len(result) == 1
            assert result[0][0] == "listener_0"

    @pytest.mark.asyncio
    async def test_process_listeners_groups_by_crew(self, mock_repositories):
        """Test process_listeners groups listeners by crew_id."""
        from src.services.flow_builder.modules.flow_processors import (
            FlowProcessorManager,
        )

        task_id_1 = str(uuid.uuid4())
        task_id_2 = str(uuid.uuid4())
        crew_id = str(uuid.uuid4())
        agent_id = str(uuid.uuid4())

        flow_config = {
            "listeners": [
                {
                    "crewId": crew_id,
                    "tasks": [{"id": task_id_1}],
                    "listenToTaskIds": ["start-task"],
                    "conditionType": "NONE",
                },
                {
                    "crewId": crew_id,  # Same crew
                    "tasks": [{"id": task_id_2}],
                    "listenToTaskIds": ["start-task"],
                    "conditionType": "NONE",
                },
            ]
        }
        all_tasks = {}

        mock_crew = MagicMock()
        mock_crew.name = "Listener Crew"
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
        ):
            mock_agent_obj = MagicMock()
            mock_agent_config.configure_agent_and_tools = AsyncMock(
                return_value=mock_agent_obj
            )

            mock_task_obj = MagicMock()
            mock_task_obj.agent = mock_agent_obj
            mock_task_config.configure_task = AsyncMock(return_value=mock_task_obj)

            result = await FlowProcessorManager.process_listeners(
                flow_config, all_tasks, mock_repositories
            )

            # Should be grouped into 1 crew
            assert len(result) == 1
            # Should have 2 tasks
            assert len(result[0][2]) == 2

    @pytest.mark.asyncio
    async def test_process_listeners_auto_and_condition(self, mock_repositories):
        """Test process_listeners auto-sets AND condition for multiple listen targets."""
        from src.services.flow_builder.modules.flow_processors import (
            FlowProcessorManager,
        )

        task_id = str(uuid.uuid4())
        crew_id = str(uuid.uuid4())
        agent_id = str(uuid.uuid4())

        flow_config = {
            "listeners": [
                {
                    "crewId": crew_id,
                    "tasks": [{"id": task_id}],
                    "listenToTaskIds": ["task-1", "task-2"],  # Multiple listen targets
                    "conditionType": "NONE",
                },
            ]
        }
        all_tasks = {}

        mock_crew = MagicMock()
        mock_crew.name = "Listener Crew"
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

        with (
            patch(
                "src.services.flow_builder.modules.agent_adapter.AgentConfig"
            ) as mock_agent_config,
            patch(
                "src.services.flow_builder.modules.task_adapter.TaskConfig"
            ) as mock_task_config,
        ):
            mock_agent_obj = MagicMock()
            mock_agent_config.configure_agent_and_tools = AsyncMock(
                return_value=mock_agent_obj
            )

            mock_task_obj = MagicMock()
            mock_task_obj.agent = mock_agent_obj
            mock_task_config.configure_task = AsyncMock(return_value=mock_task_obj)

            result = await FlowProcessorManager.process_listeners(
                flow_config, all_tasks, mock_repositories
            )

            assert len(result) == 1
            # Should have AND condition type
            assert result[0][6] == "AND"
