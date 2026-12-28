"""ExecutionService helpers: run ids, the in-memory registry, sanitizing, run names, canvas agents and tasks."""

import uuid
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, PropertyMock

import pytest

from src.services.execution.service import ExecutionService

from .support import make_service


class TestStaticUtils:
    def test_create_execution_id_returns_uuid_string(self):
        eid = ExecutionService.create_execution_id()
        assert isinstance(eid, str)
        # Should be parseable as UUID
        uuid.UUID(eid)

    def test_get_execution_returns_none_for_missing(self):
        ExecutionService.executions.clear()
        assert ExecutionService.get_execution("non-existent") is None

    def test_add_and_get_execution_from_memory(self):
        ExecutionService.executions.clear()
        ExecutionService.add_execution_to_memory(
            execution_id="abc",
            status="running",
            run_name="test-run",
        )
        data = ExecutionService.get_execution("abc")
        assert data["status"] == "running"
        assert data["run_name"] == "test-run"
        ExecutionService.executions.clear()

    def test_add_execution_with_all_params(self):
        ExecutionService.executions.clear()
        ts = datetime(2024, 1, 1)
        ExecutionService.add_execution_to_memory(
            execution_id="xyz",
            status="pending",
            run_name="my-run",
            created_at=ts,
            group_id=42,
            group_email="grp@test.com",
        )
        data = ExecutionService.get_execution("xyz")
        assert data["created_at"] == ts
        assert data["group_id"] == 42
        assert data["group_email"] == "grp@test.com"
        ExecutionService.executions.clear()

    def test_sanitize_for_database_uuid(self):
        uid = uuid.uuid4()
        result = ExecutionService.sanitize_for_database({"id": uid})
        assert result["id"] == str(uid)

    def test_sanitize_for_database_list(self):
        result = ExecutionService.sanitize_for_database({"items": [{"k": 1}]})
        assert result["items"] == [{"k": 1}]

    def test_sanitize_for_database_non_serializable(self):
        class Weird:
            def __repr__(self):
                return "weird"

        result = ExecutionService.sanitize_for_database({"obj": Weird()})
        assert isinstance(result["obj"], str)

    def test_sanitize_nested_dict(self):
        result = ExecutionService.sanitize_for_database({"outer": {"inner": 42}})
        assert result["outer"]["inner"] == 42


class TestGenerateExecutionName:
    @pytest.mark.asyncio
    async def test_returns_name_dict(self):
        svc = make_service()
        name_resp = SimpleNamespace(name="Great Run")
        svc.execution_name_service.generate_execution_name = AsyncMock(
            return_value=name_resp
        )
        from src.schemas.execution import ExecutionNameGenerationRequest

        req = ExecutionNameGenerationRequest(
            agents_yaml={"a": {"role": "r"}},
            tasks_yaml={"t": {"description": "d"}},
            model="gpt-4",
        )
        result = await svc.generate_execution_name(req)
        assert result == {"name": "Great Run"}


class TestExtractAgentsTasks:
    def _svc(self):
        return make_service()

    def _cfg_with_nodes(self, nodes, flow_config=None):
        cfg = MagicMock()
        cfg.nodes = nodes
        cfg.flow_config = flow_config or {}
        return cfg

    def test_extracts_crewnode_agents_and_tasks(self):
        svc = self._svc()
        nodes = [
            {
                "id": "c1",
                "type": "crewnode",
                "data": {
                    "label": "MyCrew",
                    "allAgents": [
                        {
                            "id": "a1",
                            "role": "researcher",
                            "goal": "g",
                            "backstory": "b",
                        }
                    ],
                    "allTasks": [
                        {
                            "id": "t1",
                            "name": "Task1",
                            "description": "desc",
                            "expected_output": "out",
                        }
                    ],
                },
            }
        ]
        cfg = self._cfg_with_nodes(nodes)
        agents, tasks = svc._extract_agents_tasks_from_flow_config(cfg)
        assert "a1" in agents
        assert agents["a1"]["role"] == "researcher"
        assert "t1" in tasks

    def test_extracts_agentnode(self):
        svc = self._svc()
        nodes = [
            {
                "id": "a-node",
                "type": "agentnode",
                "data": {
                    "agentId": "ag1",
                    "role": "analyst",
                    "goal": "g",
                    "backstory": "b",
                },
            }
        ]
        cfg = self._cfg_with_nodes(nodes)
        agents, _ = svc._extract_agents_tasks_from_flow_config(cfg)
        assert "ag1" in agents

    def test_extracts_tasknode(self):
        svc = self._svc()
        nodes = [
            {
                "id": "t-node",
                "type": "tasknode",
                "data": {
                    "taskId": "tk1",
                    "name": "MyTask",
                    "description": "desc",
                    "expectedOutput": "out",
                },
            }
        ]
        cfg = self._cfg_with_nodes(nodes)
        _, tasks = svc._extract_agents_tasks_from_flow_config(cfg)
        assert "tk1" in tasks

    def test_empty_nodes_returns_empty(self):
        svc = self._svc()
        cfg = self._cfg_with_nodes([])
        agents, tasks = svc._extract_agents_tasks_from_flow_config(cfg)
        assert agents == {}
        assert tasks == {}

    def test_no_nodes_attribute_returns_empty(self):
        svc = self._svc()
        cfg = MagicMock()
        cfg.nodes = None
        cfg.flow_config = {}
        agents, tasks = svc._extract_agents_tasks_from_flow_config(cfg)
        assert agents == {}
        assert tasks == {}

    def test_starting_points_extracted(self):
        svc = self._svc()
        cfg = MagicMock()
        cfg.nodes = []
        cfg.flow_config = {
            "startingPoints": [
                {
                    "nodeType": "crewNode",
                    "nodeData": {
                        "allAgents": [
                            {
                                "id": "ag2",
                                "role": "writer",
                                "goal": "g",
                                "backstory": "b",
                            }
                        ],
                        "allTasks": [
                            {
                                "id": "tk2",
                                "name": "T2",
                                "description": "d",
                                "expected_output": "e",
                            }
                        ],
                    },
                    "crewName": "Crew1",
                }
            ],
            "listeners": [],
        }
        agents, tasks = svc._extract_agents_tasks_from_flow_config(cfg)
        assert "ag2" in agents
        assert "crew_Crew1" in agents

    def test_listeners_extracted(self):
        svc = self._svc()
        cfg = MagicMock()
        cfg.nodes = []
        cfg.flow_config = {
            "startingPoints": [],
            "listeners": [
                {
                    "nodeType": "crewNode",
                    "nodeData": {
                        "allAgents": [{"id": "ag3", "role": "editor"}],
                        "allTasks": [
                            {
                                "id": "tk3",
                                "name": "T3",
                                "description": "d",
                                "expected_output": "e",
                            }
                        ],
                    },
                    "crewName": "Crew2",
                }
            ],
        }
        agents, tasks = svc._extract_agents_tasks_from_flow_config(cfg)
        assert "ag3" in agents

    def test_exception_returns_empty_dicts(self):
        svc = self._svc()
        cfg = MagicMock()
        # Make nodes property raise
        type(cfg).nodes = PropertyMock(side_effect=Exception("whoops"))
        agents, tasks = svc._extract_agents_tasks_from_flow_config(cfg)
        assert agents == {}
        assert tasks == {}
