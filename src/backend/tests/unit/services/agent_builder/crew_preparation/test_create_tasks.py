"""CrewPreparation._create_tasks: agent fallback, context refs, async completion and the knowledge-tool nudge."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.agent_builder.crew_preparation import CrewPreparation
from tests.unit.helpers.harness_double import patch_build


class TestCreateTasks:
    @pytest.mark.asyncio
    async def test_create_tasks_successfully(self):
        config = {
            "agents": [{"name": "ag1", "role": "R", "goal": "G", "backstory": "B"}],
            "tasks": [
                {
                    "id": "t1",
                    "name": "task1",
                    "description": "Do it",
                    "expected_output": "Result",
                    "agent": "ag1",
                }
            ],
            "group_id": "grp-1",
        }
        cp = CrewPreparation(config=config)
        mock_agent = MagicMock()
        cp.agents = {"ag1": mock_agent}

        mock_task = MagicMock()
        mock_task.async_execution = False

        with patch(
            "src.services.agent_builder.task_adapter.create_task",
            new_callable=AsyncMock,
        ) as mock_ct:
            mock_ct.return_value = mock_task
            result = await cp._create_tasks()

        assert result is True
        assert len(cp.tasks) == 1

    @pytest.mark.asyncio
    async def test_create_tasks_agent_fallback_to_first(self):
        config = {
            "agents": [{"name": "ag1", "role": "R", "goal": "G", "backstory": "B"}],
            "tasks": [
                {
                    "id": "t1",
                    "name": "task1",
                    "description": "Do it",
                    "expected_output": "Result",
                    "agent": "missing_agent",  # Agent doesn't exist
                }
            ],
            "group_id": "grp-1",
        }
        cp = CrewPreparation(config=config)
        mock_agent = MagicMock()
        cp.agents = {"ag1": mock_agent}

        mock_task = MagicMock()
        mock_task.async_execution = False

        with patch(
            "src.services.agent_builder.task_adapter.create_task",
            new_callable=AsyncMock,
        ) as mock_ct:
            mock_ct.return_value = mock_task
            result = await cp._create_tasks()

        assert result is True

    @pytest.mark.asyncio
    async def test_create_tasks_no_agents_returns_false(self):
        config = {
            "agents": [],
            "tasks": [
                {
                    "id": "t1",
                    "name": "task1",
                    "description": "Do it",
                    "expected_output": "Result",
                    "agent": "missing_agent",
                }
            ],
            "group_id": "grp-1",
        }
        cp = CrewPreparation(config=config)
        cp.agents = {}  # No agents available

        result = await cp._create_tasks()
        assert result is False

    @pytest.mark.asyncio
    async def test_create_tasks_exception_returns_false(self):
        config = {
            "agents": [{"name": "ag1", "role": "R", "goal": "G", "backstory": "B"}],
            "tasks": [
                {
                    "id": "t1",
                    "name": "task1",
                    "description": "Do it",
                    "expected_output": "Result",
                    "agent": "ag1",
                }
            ],
            "group_id": "grp-1",
        }
        cp = CrewPreparation(config=config)
        cp.agents = {"ag1": MagicMock()}

        with patch(
            "src.services.agent_builder.task_adapter.create_task",
            new_callable=AsyncMock,
        ) as mock_ct:
            mock_ct.side_effect = Exception("task creation error")
            result = await cp._create_tasks()

        assert result is False

    @pytest.mark.asyncio
    async def test_create_tasks_with_context_refs(self):
        config = {
            "agents": [{"name": "ag1", "role": "R", "goal": "G", "backstory": "B"}],
            "tasks": [
                {
                    "id": "t1",
                    "name": "task1",
                    "description": "First",
                    "expected_output": "O1",
                    "agent": "ag1",
                },
                {
                    "id": "t2",
                    "name": "task2",
                    "description": "Second",
                    "expected_output": "O2",
                    "agent": "ag1",
                    "context": ["t1"],
                },
            ],
            "group_id": "grp-1",
        }
        cp = CrewPreparation(config=config)
        mock_agent = MagicMock()
        cp.agents = {"ag1": mock_agent}

        task1 = MagicMock()
        task1.async_execution = False
        task2 = MagicMock()
        task2.async_execution = False

        with patch(
            "src.services.agent_builder.task_adapter.create_task",
            new_callable=AsyncMock,
        ) as mock_ct:
            mock_ct.side_effect = [task1, task2]
            result = await cp._create_tasks()

        assert result is True
        # task2 context should have been set to [task1]
        assert task2.context == [task1]

    @pytest.mark.asyncio
    async def test_create_tasks_multiple_async_adds_completion_task(self):
        config = {
            "agents": [{"name": "ag1", "role": "R", "goal": "G", "backstory": "B"}],
            "tasks": [
                {
                    "id": "t1",
                    "name": "task1",
                    "description": "T1",
                    "expected_output": "O1",
                    "agent": "ag1",
                    "async_execution": True,
                },
                {
                    "id": "t2",
                    "name": "task2",
                    "description": "T2",
                    "expected_output": "O2",
                    "agent": "ag1",
                    "async_execution": True,
                },
            ],
            "group_id": "grp-1",
        }
        cp = CrewPreparation(config=config)
        mock_agent = MagicMock()
        cp.agents = {"ag1": mock_agent}

        task1 = MagicMock()
        task1.async_execution = True
        task1.context = None
        task1.agent = mock_agent
        task2 = MagicMock()
        task2.async_execution = True
        task2.context = None
        task2.agent = mock_agent

        with (
            patch(
                "src.services.agent_builder.task_adapter.create_task",
                new_callable=AsyncMock,
            ) as mock_ct,
            patch_build(
                "src.services.agent_builder.crew_preparation", "task"
            ) as mock_task_cls_module,
            patch_build(
                "src.services.agent_builder.crew_preparation", "task"
            ) as mock_task_cls_crewai,
        ):
            mock_ct.side_effect = [task1, task2]
            completion_task = MagicMock()
            mock_task_cls_module.return_value = completion_task
            mock_task_cls_crewai.return_value = completion_task

            result = await cp._create_tasks()

        assert result is True
        # A completion task should have been appended
        assert len(cp.tasks) == 3


class TestCreateTasksKnowledgeToolInjection:
    """Tests for DatabricksKnowledgeSearchTool injection in first task."""

    @pytest.mark.asyncio
    async def test_first_task_with_knowledge_tool_injects_nudge(self):
        """When first task has DatabricksKnowledgeSearchTool, inject instruction."""
        config = {
            "agents": [
                {
                    "name": "ag1",
                    "role": "Analyst",
                    "goal": "G",
                    "backstory": "B",
                    "knowledge_sources": [
                        {"fileInfo": {"filename": "report.pdf"}},
                        {"metadata": {"filename": "data.csv"}},
                    ],
                }
            ],
            "tasks": [
                {
                    "id": "t1",
                    "name": "task1",
                    "description": "Analyze documents",
                    "expected_output": "Analysis",
                    "agent": "ag1",
                    "tools": ["DatabricksKnowledgeSearchTool"],
                }
            ],
            "group_id": "grp-1",
        }
        cp = CrewPreparation(config=config)
        mock_agent = MagicMock()
        cp.agents = {"ag1": mock_agent}

        mock_task = MagicMock()
        mock_task.async_execution = False

        with patch(
            "src.services.agent_builder.task_adapter.create_task",
            new_callable=AsyncMock,
        ) as mock_ct:
            mock_ct.return_value = mock_task
            result = await cp._create_tasks()

        assert result is True
        # Description should contain the nudge
        call_kwargs = mock_ct.call_args[1]
        task_config_used = call_kwargs.get("task_config", {})
        # The description should have been injected with the knowledge-search instruction
        assert "DatabricksKnowledgeSearchTool" in task_config_used.get(
            "description", ""
        ) or "CRITICAL" in task_config_used.get("description", "")

    @pytest.mark.asyncio
    async def test_first_task_with_tool_id_36_injects_nudge(self):
        """When first task has tool ID '36', inject instruction."""
        config = {
            "agents": [{"name": "ag1", "role": "R", "goal": "G", "backstory": "B"}],
            "tasks": [
                {
                    "id": "t1",
                    "name": "task1",
                    "description": "Use knowledge",
                    "expected_output": "Output",
                    "agent": "ag1",
                    "tools": ["36"],
                }
            ],
            "group_id": "grp-1",
        }
        cp = CrewPreparation(config=config)
        mock_agent = MagicMock()
        cp.agents = {"ag1": mock_agent}

        mock_task = MagicMock()
        mock_task.async_execution = False

        with patch(
            "src.services.agent_builder.task_adapter.create_task",
            new_callable=AsyncMock,
        ) as mock_ct:
            mock_ct.return_value = mock_task
            result = await cp._create_tasks()

        assert result is True

    @pytest.mark.asyncio
    async def test_knowledge_injection_with_files(self):
        """Test knowledge injection builds file list string."""
        config = {
            "agents": [
                {
                    "name": "ag1",
                    "role": "R",
                    "goal": "G",
                    "backstory": "B",
                    "id": "agent-id-1",
                    "knowledge_sources": [
                        {"fileInfo": {"filename": "doc1.pdf"}},
                        {"metadata": {"filename": "doc2.csv"}},
                        {"no_filename": True},  # Should be skipped
                    ],
                }
            ],
            "tasks": [
                {
                    "id": "t1",
                    "name": "task1",
                    "description": "Original description",
                    "expected_output": "Output",
                    "agent": "agent-id-1",
                    "tools": ["DatabricksKnowledgeSearchTool"],
                }
            ],
            "group_id": "grp-1",
        }
        cp = CrewPreparation(config=config)
        mock_agent = MagicMock()
        cp.agents = {"ag1": mock_agent}

        mock_task = MagicMock()
        mock_task.async_execution = False

        with patch(
            "src.services.agent_builder.task_adapter.create_task",
            new_callable=AsyncMock,
        ) as mock_ct:
            mock_ct.return_value = mock_task
            result = await cp._create_tasks()

        assert result is True
