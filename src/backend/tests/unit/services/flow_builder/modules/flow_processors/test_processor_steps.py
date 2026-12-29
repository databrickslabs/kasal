"""FlowProcessorManager: uuid coercion and processing starting points, listeners and routers."""

import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.flow_builder.modules.flow_processors import (
    FlowProcessorManager,
    _to_uuid,
)


class TestToUuid:

    def test_uuid_passthrough(self):
        fid = uuid.uuid4()
        assert _to_uuid(fid) == fid

    def test_string_conversion(self):
        fid = uuid.uuid4()
        result = _to_uuid(str(fid))
        assert result == fid

    def test_invalid_type_raises(self):
        with pytest.raises(ValueError):
            _to_uuid(12345)


class TestProcessStartingPoints:

    @pytest.mark.asyncio
    async def test_empty_flow_config_returns_empty(self):
        result = await FlowProcessorManager.process_starting_points(
            flow_config={}, all_tasks={}, repositories={}
        )
        assert result == []

    @pytest.mark.asyncio
    async def test_no_task_repo_returns_empty(self):
        flow_config = {
            "startingPoints": [{"crewId": str(uuid.uuid4()), "taskId": "t1"}]
        }
        result = await FlowProcessorManager.process_starting_points(
            flow_config=flow_config, all_tasks={}, repositories={}  # No task repo
        )
        assert result == []

    @pytest.mark.asyncio
    async def test_crew_not_found_continues(self):
        crew_id = str(uuid.uuid4())
        task_id = str(uuid.uuid4())
        flow_config = {"startingPoints": [{"crewId": crew_id, "taskId": task_id}]}

        task_repo = MagicMock()
        crew_repo = MagicMock()
        crew_repo.get = AsyncMock(return_value=None)

        result = await FlowProcessorManager.process_starting_points(
            flow_config=flow_config,
            all_tasks={},
            repositories={"task": task_repo, "crew": crew_repo},
        )
        assert result == []

    @pytest.mark.asyncio
    async def test_task_not_found_in_db_no_nodes_skipped(self):
        crew_id = str(uuid.uuid4())
        task_id = str(uuid.uuid4())
        flow_config = {"startingPoints": [{"crewId": crew_id, "taskId": task_id}]}

        task_repo = MagicMock()
        task_repo.get = AsyncMock(return_value=None)

        crew_data = MagicMock()
        crew_data.name = "Test Crew"
        crew_data.nodes = []
        crew_data.edges = []
        crew_repo = MagicMock()
        crew_repo.get = AsyncMock(return_value=crew_data)

        result = await FlowProcessorManager.process_starting_points(
            flow_config=flow_config,
            all_tasks={},
            repositories={"task": task_repo, "crew": crew_repo},
        )
        assert result == []

    @pytest.mark.asyncio
    async def test_agent_id_not_resolved_skipped(self):
        crew_id = str(uuid.uuid4())
        task_id = str(uuid.uuid4())
        flow_config = {"startingPoints": [{"crewId": crew_id, "taskId": task_id}]}

        task_data = SimpleNamespace(
            id=task_id,
            name="Task",
            description="desc",
            expected_output="output",
            agent_id=None,  # No agent_id
            tools=[],
            tool_configs={},
            async_execution=False,
            config={},
            memory=False,
            markdown=False,
            guardrail=None,
        )
        task_repo = MagicMock()
        task_repo.get = AsyncMock(return_value=task_data)

        crew_data = MagicMock()
        crew_data.name = "Test Crew"
        crew_data.nodes = []
        crew_data.edges = []
        crew_data.tool_configs = {}
        crew_repo = MagicMock()
        crew_repo.get = AsyncMock(return_value=crew_data)

        result = await FlowProcessorManager.process_starting_points(
            flow_config=flow_config,
            all_tasks={},
            repositories={"task": task_repo, "crew": crew_repo},
        )
        assert result == []

    @pytest.mark.asyncio
    async def test_successful_starting_point(self):
        crew_id = str(uuid.uuid4())
        task_id = str(uuid.uuid4())
        agent_id = str(uuid.uuid4())

        # startingPoints uses taskId (singular), not taskIds
        flow_config = {"startingPoints": [{"crewId": crew_id, "taskId": task_id}]}

        task_data = SimpleNamespace(
            id=task_id,
            name="Task",
            description="desc",
            expected_output="output",
            agent_id=agent_id,
            tools=[],
            tool_configs={},
            async_execution=False,
            config={},
            memory=False,
            markdown=False,
            guardrail=None,
        )
        task_repo = MagicMock()
        task_repo.get = AsyncMock(return_value=task_data)

        agent_data = MagicMock()
        agent_data.id = agent_id
        agent_repo = MagicMock()
        agent_repo.get = AsyncMock(return_value=agent_data)

        crew_data = MagicMock()
        crew_data.name = "Test Crew"
        crew_data.nodes = []
        crew_data.edges = []
        crew_data.tool_configs = {}
        crew_repo = MagicMock()
        crew_repo.get = AsyncMock(return_value=crew_data)

        mock_agent_obj = MagicMock()
        mock_task_obj = MagicMock()
        mock_task_obj.async_execution = False

        with (
            patch(
                "src.services.flow_builder.modules.agent_adapter.AgentConfig.configure_agent_and_tools",
                new=AsyncMock(return_value=mock_agent_obj),
            ),
            patch(
                "src.services.flow_builder.modules.task_adapter.TaskConfig.configure_task",
                new=AsyncMock(return_value=mock_task_obj),
            ),
        ):
            result = await FlowProcessorManager.process_starting_points(
                flow_config=flow_config,
                all_tasks={},
                repositories={
                    "task": task_repo,
                    "crew": crew_repo,
                    "agent": agent_repo,
                },
            )

        assert len(result) == 1
        assert result[0][0] == "starting_point_0"


class TestProcessListeners:

    @pytest.mark.asyncio
    async def test_empty_listeners_returns_empty(self):
        result = await FlowProcessorManager.process_listeners(
            flow_config={}, all_tasks={}, repositories={}
        )
        assert result == []

    @pytest.mark.asyncio
    async def test_no_task_repo_returns_empty(self):
        flow_config = {
            "listeners": [
                {"crewId": str(uuid.uuid4()), "taskIds": ["t1"], "listenTo": ["sp0"]}
            ]
        }
        result = await FlowProcessorManager.process_listeners(
            flow_config=flow_config, all_tasks={}, repositories={}
        )
        assert result == []

    @pytest.mark.asyncio
    async def test_crew_not_found_continues(self):
        crew_id = str(uuid.uuid4())
        flow_config = {
            "listeners": [
                {
                    "crewId": crew_id,
                    "taskIds": ["t1"],
                    "listenTo": ["sp0"],
                    "conditionType": "NONE",
                }
            ]
        }

        task_repo = MagicMock()
        crew_repo = MagicMock()
        crew_repo.get = AsyncMock(return_value=None)

        result = await FlowProcessorManager.process_listeners(
            flow_config=flow_config,
            all_tasks={},
            repositories={"task": task_repo, "crew": crew_repo},
        )
        assert result == []

    @pytest.mark.asyncio
    async def test_successful_listener(self):
        crew_id = str(uuid.uuid4())
        task_id = str(uuid.uuid4())
        agent_id = str(uuid.uuid4())

        flow_config = {
            "listeners": [
                {
                    "crewId": crew_id,
                    "tasks": [{"id": task_id}],
                    "listenToTaskIds": ["starting_point_0"],
                    "conditionType": "NONE",
                    "crewName": "Listener Crew",
                }
            ]
        }

        task_data = SimpleNamespace(
            id=task_id,
            name="Listener Task",
            description="desc",
            expected_output="output",
            agent_id=agent_id,
            tools=[],
            tool_configs={},
            async_execution=False,
            config={},
            memory=False,
            markdown=False,
            guardrail=None,
        )
        task_repo = MagicMock()
        task_repo.get = AsyncMock(return_value=task_data)

        agent_data = MagicMock()
        agent_data.id = agent_id
        agent_repo = MagicMock()
        agent_repo.get = AsyncMock(return_value=agent_data)

        crew_data = MagicMock()
        crew_data.name = "Listener Crew"
        crew_data.nodes = []
        crew_data.edges = []
        crew_data.tool_configs = {}
        crew_repo = MagicMock()
        crew_repo.get = AsyncMock(return_value=crew_data)

        mock_agent_obj = MagicMock()
        mock_task_obj = MagicMock()
        mock_task_obj.async_execution = False

        with (
            patch(
                "src.services.flow_builder.modules.agent_adapter.AgentConfig.configure_agent_and_tools",
                new=AsyncMock(return_value=mock_agent_obj),
            ),
            patch(
                "src.services.flow_builder.modules.task_adapter.TaskConfig.configure_task",
                new=AsyncMock(return_value=mock_task_obj),
            ),
        ):
            result = await FlowProcessorManager.process_listeners(
                flow_config=flow_config,
                all_tasks={},
                repositories={
                    "task": task_repo,
                    "crew": crew_repo,
                    "agent": agent_repo,
                },
            )

        assert len(result) == 1
        assert result[0][0] == "listener_0"


class TestProcessRouters:

    @pytest.mark.asyncio
    async def test_empty_routers_returns_empty(self):
        result = await FlowProcessorManager.process_routers(
            flow_config={}, all_tasks={}, repositories={}
        )
        assert result == []

    @pytest.mark.asyncio
    async def test_no_task_repo_returns_empty(self):
        flow_config = {"routers": [{"listenToCrewId": "sp0", "routes": {}}]}
        result = await FlowProcessorManager.process_routers(
            flow_config=flow_config, all_tasks={}, repositories={}
        )
        assert result == []

    @pytest.mark.asyncio
    async def test_router_missing_listen_to(self):
        flow_config = {"routers": [{"routes": {}}]}  # No listenTo
        task_repo = MagicMock()
        crew_repo = MagicMock()
        result = await FlowProcessorManager.process_routers(
            flow_config=flow_config,
            all_tasks={},
            repositories={"task": task_repo, "crew": crew_repo},
        )
        assert result == []

    @pytest.mark.asyncio
    async def test_router_empty_route_task_configs(self):
        flow_config = {
            "routers": [
                {
                    "listenToCrewId": "sp0",
                    "routes": {"route_a": []},  # Empty list
                    "routeConditions": {"route_a": "condition_a"},
                }
            ]
        }
        task_repo = MagicMock()
        crew_repo = MagicMock()
        result = await FlowProcessorManager.process_routers(
            flow_config=flow_config,
            all_tasks={},
            repositories={"task": task_repo, "crew": crew_repo},
        )
        assert result == []

    @pytest.mark.asyncio
    async def test_router_crew_not_found(self):
        crew_id = str(uuid.uuid4())
        task_id = str(uuid.uuid4())
        flow_config = {
            "routers": [
                {
                    "listenToCrewId": "sp0",
                    "routes": {"route_a": [{"id": task_id, "crewId": crew_id}]},
                    "routeConditions": {},
                }
            ]
        }
        task_repo = MagicMock()
        task_repo.get = AsyncMock(return_value=None)
        crew_repo = MagicMock()
        crew_repo.get = AsyncMock(return_value=None)

        result = await FlowProcessorManager.process_routers(
            flow_config=flow_config,
            all_tasks={},
            repositories={"task": task_repo, "crew": crew_repo},
        )
        assert result == []

    @pytest.mark.asyncio
    async def test_router_route_missing_crew_id(self):
        task_id = str(uuid.uuid4())
        flow_config = {
            "routers": [
                {
                    "listenToCrewId": "sp0",
                    "routes": {"route_a": [{"id": task_id}]},  # No crewId
                    "routeConditions": {},
                }
            ]
        }
        task_repo = MagicMock()
        crew_repo = MagicMock()

        result = await FlowProcessorManager.process_routers(
            flow_config=flow_config,
            all_tasks={},
            repositories={"task": task_repo, "crew": crew_repo},
        )
        assert result == []

    @pytest.mark.asyncio
    async def test_successful_router(self):
        crew_id = str(uuid.uuid4())
        task_id = str(uuid.uuid4())
        agent_id = str(uuid.uuid4())

        flow_config = {
            "routers": [
                {
                    "listenToCrewId": "starting_point_0",
                    "routes": {"route_a": [{"id": task_id, "crewId": crew_id}]},
                    "routeConditions": {"route_a": "result == 'A'"},
                }
            ]
        }

        task_data = SimpleNamespace(
            id=task_id,
            name="Router Task",
            description="desc",
            expected_output="output",
            agent_id=agent_id,
            tools=[],
            tool_configs={},
            async_execution=False,
            config={},
            memory=False,
            markdown=False,
            guardrail=None,
        )
        task_repo = MagicMock()
        task_repo.get = AsyncMock(return_value=task_data)

        agent_data = MagicMock()
        agent_repo = MagicMock()
        agent_repo.get = AsyncMock(return_value=agent_data)

        crew_data = MagicMock()
        crew_data.name = "Router Crew"
        crew_data.nodes = []
        crew_data.edges = []
        crew_data.tool_configs = {}
        crew_repo = MagicMock()
        crew_repo.get = AsyncMock(return_value=crew_data)

        mock_agent_obj = MagicMock()
        mock_task_obj = MagicMock()

        with (
            patch(
                "src.services.flow_builder.modules.agent_adapter.AgentConfig.configure_agent_and_tools",
                new=AsyncMock(return_value=mock_agent_obj),
            ),
            patch(
                "src.services.flow_builder.modules.task_adapter.TaskConfig.configure_task",
                new=AsyncMock(return_value=mock_task_obj),
            ),
        ):
            result = await FlowProcessorManager.process_routers(
                flow_config=flow_config,
                all_tasks={},
                repositories={
                    "task": task_repo,
                    "crew": crew_repo,
                    "agent": agent_repo,
                },
            )

        assert len(result) == 1
        assert result[0][0] == "router_0"
