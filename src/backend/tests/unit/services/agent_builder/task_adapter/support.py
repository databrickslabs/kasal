"""Helpers for the create_task suites that patch out its collaborators and the built task."""

from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

from src.services.agent_builder.task_adapter import create_task
from tests.unit.helpers.harness_double import patch_build


def base_task_config(**overrides):
    cfg = {
        "description": "Analyse the data",
        "expected_output": "Analysis report",
    }
    cfg.update(overrides)
    return cfg


def make_agent(role="Analyst"):
    agent = MagicMock()
    agent.role = role
    agent._agent_key = "agent_key"
    agent.id = None
    agent._agent_id = None
    return agent


@contextmanager
def task_deps(agent):
    """Patch create_task's collaborators: MCP, sessions, the built task, Databricks config, memory backend."""
    with (
        patch("src.services.mcp.mcp_client.service.MCPService"),
        patch("src.services.tools.mcp_integration.MCPIntegration") as mcp,
        patch("src.db.session.routed_scoped_session") as scoped_session,
        patch_build("src.services.agent_builder.task_adapter", "task") as task_cls,
        patch(
            "src.services.databricks.workspace.service.DatabricksService"
        ) as databricks_service,
        patch(
            "src.services.memory.config.backend_service.MemoryBackendService"
        ) as memory_service,
    ):
        mcp.create_mcp_tools_for_task = AsyncMock(return_value=[])
        session = AsyncMock()
        session.__aenter__ = AsyncMock(return_value=session)
        session.__aexit__ = AsyncMock(return_value=None)
        scoped_session.return_value = session
        task_cls.return_value = MagicMock(tools=[], agent=agent)
        databricks_service.return_value.get_databricks_config = AsyncMock(
            return_value=MagicMock(volume_enabled=False)
        )
        memory_service.return_value.get_active_config = AsyncMock(return_value=None)
        yield SimpleNamespace(
            mcp=mcp,
            scoped_session=scoped_session,
            task_cls=task_cls,
            databricks_service=databricks_service,
            memory_service=memory_service,
        )


async def create_task_patched(task_key, task_config, agent, **kwargs):
    """Call create_task with its collaborators patched; return (task, task-class mock)."""
    with task_deps(agent) as deps:
        task = await create_task(
            task_key=task_key, task_config=task_config, agent=agent, **kwargs
        )
    return task, deps.task_cls
