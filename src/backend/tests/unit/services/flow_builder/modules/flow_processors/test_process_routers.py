"""FlowProcessorManager.process_routers: routes, missing crews and tasks, and error handling."""

import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest


class TestProcessRouters:
    """Tests for process_routers method."""

    @pytest.fixture
    def mock_repositories(self):
        """Create mock repositories."""
        return {
            "task": AsyncMock(),
            "agent": AsyncMock(),
            "crew": AsyncMock(),
        }

    @pytest.mark.asyncio
    async def test_process_routers_no_task_repo(self):
        """Test process_routers returns empty when no task repo."""
        from src.services.flow_builder.modules.flow_processors import (
            FlowProcessorManager,
        )

        flow_config = {"routers": [{"name": "router-1"}]}
        all_tasks = {}

        result = await FlowProcessorManager.process_routers(
            flow_config, all_tasks, None
        )

        assert result == []

    @pytest.mark.asyncio
    async def test_process_routers_missing_listen_to(self, mock_repositories):
        """Test process_routers skips entries without listenTo."""
        from src.services.flow_builder.modules.flow_processors import (
            FlowProcessorManager,
        )

        flow_config = {
            "routers": [{"name": "router-1", "routes": {}}]
        }  # Missing listenTo
        all_tasks = {}

        result = await FlowProcessorManager.process_routers(
            flow_config, all_tasks, mock_repositories
        )

        assert result == []

    @pytest.mark.asyncio
    async def test_process_routers_empty_routes(self, mock_repositories):
        """Test process_routers handles empty routes."""
        from src.services.flow_builder.modules.flow_processors import (
            FlowProcessorManager,
        )

        flow_config = {
            "routers": [
                {"name": "router-1", "listenToCrewId": "starting_point_0", "routes": {}}
            ]
        }
        all_tasks = {}

        result = await FlowProcessorManager.process_routers(
            flow_config, all_tasks, mock_repositories
        )

        assert result == []

    @pytest.mark.asyncio
    async def test_process_routers_route_no_crew_id(self, mock_repositories):
        """Test process_routers handles route without crew_id."""
        from src.services.flow_builder.modules.flow_processors import (
            FlowProcessorManager,
        )

        task_id = str(uuid.uuid4())
        flow_config = {
            "routers": [
                {
                    "name": "router-1",
                    "listenToCrewId": "starting_point_0",
                    "routes": {"success": [{"id": task_id}]},  # No crewId
                    "routeConditions": {},
                }
            ]
        }
        all_tasks = {}

        result = await FlowProcessorManager.process_routers(
            flow_config, all_tasks, mock_repositories
        )

        assert result == []

    @pytest.mark.asyncio
    async def test_process_routers_crew_not_found(self, mock_repositories):
        """Test process_routers handles crew not found."""
        from src.services.flow_builder.modules.flow_processors import (
            FlowProcessorManager,
        )

        task_id = str(uuid.uuid4())
        crew_id = str(uuid.uuid4())
        flow_config = {
            "routers": [
                {
                    "name": "router-1",
                    "listenToCrewId": "starting_point_0",
                    "routes": {"success": [{"id": task_id, "crewId": crew_id}]},
                    "routeConditions": {},
                }
            ]
        }
        all_tasks = {}

        mock_repositories["crew"].get = AsyncMock(return_value=None)

        result = await FlowProcessorManager.process_routers(
            flow_config, all_tasks, mock_repositories
        )

        assert result == []

    @pytest.mark.asyncio
    async def test_process_routers_success(self, mock_repositories):
        """Test process_routers successfully processes routers."""
        from src.services.flow_builder.modules.flow_processors import (
            FlowProcessorManager,
        )

        task_id = str(uuid.uuid4())
        crew_id = str(uuid.uuid4())
        agent_id = str(uuid.uuid4())

        flow_config = {
            "routers": [
                {
                    "name": "router-1",
                    "listenToCrewId": "starting_point_0",
                    "routes": {"success": [{"id": task_id, "crewId": crew_id}]},
                    "routeConditions": {"success": 'state.get("result") == True'},
                }
            ]
        }
        all_tasks = {}

        mock_crew = MagicMock()
        mock_crew.name = "Route Crew"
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

            result = await FlowProcessorManager.process_routers(
                flow_config, all_tasks, mock_repositories
            )

            assert len(result) == 1
            assert result[0][0] == "router_0"

    @pytest.mark.asyncio
    async def test_process_routers_multiple_routes(self, mock_repositories):
        """Test process_routers handles multiple routes."""
        from src.services.flow_builder.modules.flow_processors import (
            FlowProcessorManager,
        )

        task_id_1 = str(uuid.uuid4())
        task_id_2 = str(uuid.uuid4())
        crew_id = str(uuid.uuid4())
        agent_id = str(uuid.uuid4())

        flow_config = {
            "routers": [
                {
                    "name": "router-1",
                    "listenToCrewId": "starting_point_0",
                    "routes": {
                        "success": [{"id": task_id_1, "crewId": crew_id}],
                        "failure": [{"id": task_id_2, "crewId": crew_id}],
                    },
                    "routeConditions": {
                        "success": 'state.get("result") == True',
                        "failure": 'state.get("result") == False',
                    },
                }
            ]
        }
        all_tasks = {}

        mock_crew = MagicMock()
        mock_crew.name = "Route Crew"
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

            result = await FlowProcessorManager.process_routers(
                flow_config, all_tasks, mock_repositories
            )

            assert len(result) == 1
            # Should have 2 routes
            assert len(result[0][1]) == 2

    @pytest.mark.asyncio
    async def test_process_routers_exception_handling(self, mock_repositories):
        """Test process_routers handles exceptions gracefully."""
        from src.services.flow_builder.modules.flow_processors import (
            FlowProcessorManager,
        )

        task_id = str(uuid.uuid4())
        crew_id = str(uuid.uuid4())

        flow_config = {
            "routers": [
                {
                    "name": "router-1",
                    "listenToCrewId": "starting_point_0",
                    "routes": {"success": [{"id": task_id, "crewId": crew_id}]},
                    "routeConditions": {},
                }
            ]
        }
        all_tasks = {}

        mock_repositories["crew"].get = AsyncMock(
            side_effect=Exception("Database error")
        )

        result = await FlowProcessorManager.process_routers(
            flow_config, all_tasks, mock_repositories
        )

        assert result == []

    @pytest.mark.asyncio
    async def test_process_routers_task_not_found(self, mock_repositories):
        """Test process_routers handles task not found."""
        from src.services.flow_builder.modules.flow_processors import (
            FlowProcessorManager,
        )

        task_id = str(uuid.uuid4())
        crew_id = str(uuid.uuid4())

        flow_config = {
            "routers": [
                {
                    "name": "router-1",
                    "listenToCrewId": "starting_point_0",
                    "routes": {"success": [{"id": task_id, "crewId": crew_id}]},
                    "routeConditions": {},
                }
            ]
        }
        all_tasks = {}

        mock_crew = MagicMock()
        mock_crew.name = "Route Crew"
        mock_crew.nodes = []
        mock_crew.edges = []
        mock_crew.tool_configs = {}

        mock_repositories["crew"].get = AsyncMock(return_value=mock_crew)
        mock_repositories["task"].get = AsyncMock(return_value=None)

        result = await FlowProcessorManager.process_routers(
            flow_config, all_tasks, mock_repositories
        )

        assert result == []
