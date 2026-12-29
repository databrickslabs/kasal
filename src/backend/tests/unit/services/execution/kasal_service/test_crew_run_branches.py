"""prepare_and_run_crew branches: YAML and database agents, process modes, planning LLM and fallbacks."""

import asyncio
import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.models.execution_status import ExecutionStatus
from src.services.execution.kasal_service import KasalExecutionService, executions
from src.utils.user_context import GroupContext

from .support import CTX, make_config, make_group_context


@pytest.mark.asyncio
async def test_prepare_and_run_crew_agents_yaml_path():
    svc = KasalExecutionService()
    exec_id = str(uuid.uuid4())
    executions[exec_id] = {"run_name": "Test Run", "status": "RUNNING"}

    config = make_config(
        agents_yaml={
            "agent_1": {
                "name": "researcher",
                "role": "Researcher",
                "tool_configs": {"key": "val"},
            }
        },
        tasks_yaml={
            "task_1": {
                "name": "task one",
                "description": "do research",
                "tool_configs": {},
            }
        },
    )

    mock_engine = AsyncMock()
    mock_engine._init_task = asyncio.Future()
    mock_engine._init_task.set_result(None)
    mock_engine.run_execution = AsyncMock(return_value={"status": "running"})

    mock_agent_svc = AsyncMock()
    mock_agent_svc.find_by_name = AsyncMock(return_value=None)
    mock_agent_svc.get = AsyncMock(return_value=None)

    mock_task_svc = AsyncMock()
    mock_task_svc.find_by_name = AsyncMock(return_value=None)
    mock_task_svc.get = AsyncMock(return_value=None)

    mock_session = AsyncMock()
    mock_session.__aenter__ = AsyncMock(return_value=mock_session)
    mock_session.__aexit__ = AsyncMock(return_value=None)

    with (
        patch(
            "src.services.execution.kasal_service.EngineFactory.get_engine",
            new_callable=AsyncMock,
            return_value=mock_engine,
        ),
        patch(
            "src.services.execution.kasal_service.routed_scoped_session",
            return_value=mock_session,
        ),
        patch(
            "src.services.execution.kasal_service.AgentService",
            return_value=mock_agent_svc,
        ),
        patch(
            "src.services.execution.kasal_service.TaskService",
            return_value=mock_task_svc,
        ),
        patch(
            "src.services.execution.kasal_service.ExecutionStatusService.update_status",
            new_callable=AsyncMock,
        ),
    ):
        result = await svc.prepare_and_run_crew(exec_id, config, group_context=CTX)
        assert result["execution_id"] == exec_id


@pytest.mark.asyncio
async def test_prepare_and_run_crew_with_db_agent():
    svc = KasalExecutionService()
    exec_id = str(uuid.uuid4())
    executions[exec_id] = {"run_name": "Run", "status": "RUNNING"}

    config = make_config(
        agents_yaml={"agent_1": {"role": "Worker"}},
        tasks_yaml={"task_1": {"description": "do work"}},
    )

    mock_engine = AsyncMock()
    mock_engine.run_execution = AsyncMock(return_value={})

    db_agent = MagicMock()
    db_agent.tool_configs = {"key": "value"}

    db_task = MagicMock()
    db_task.tool_configs = {"task_key": "task_val"}

    # The stored rows are read by id, group-checked; there is no name lookup.
    mock_agent_svc = AsyncMock()
    mock_agent_svc.get_with_group_check = AsyncMock(return_value=db_agent)

    mock_task_svc = AsyncMock()
    mock_task_svc.get_with_group_check = AsyncMock(return_value=db_task)

    mock_session = AsyncMock()
    mock_session.__aenter__ = AsyncMock(return_value=mock_session)
    mock_session.__aexit__ = AsyncMock(return_value=None)

    with (
        patch(
            "src.services.execution.kasal_service.EngineFactory.get_engine",
            new_callable=AsyncMock,
            return_value=mock_engine,
        ),
        patch(
            "src.services.execution.kasal_service.routed_scoped_session",
            return_value=mock_session,
        ),
        patch(
            "src.services.execution.kasal_service.AgentService",
            return_value=mock_agent_svc,
        ),
        patch(
            "src.services.execution.kasal_service.TaskService",
            return_value=mock_task_svc,
        ),
        patch(
            "src.services.execution.kasal_service.ExecutionStatusService.update_status",
            new_callable=AsyncMock,
        ),
    ):
        result = await svc.prepare_and_run_crew(
            exec_id, config, group_context=GroupContext(group_ids=["g1"])
        )
        assert result["execution_id"] == exec_id
    run_config = mock_engine.run_execution.await_args.args[1]
    assert run_config["agents"][0]["tool_configs"] == {"key": "value"}
    assert run_config["tasks"][0]["tool_configs"] == {"task_key": "task_val"}


@pytest.mark.asyncio
async def test_prepare_and_run_crew_with_agents_yaml_empty_dict():
    """Test with empty agents_yaml - falls through to warnings."""
    svc = KasalExecutionService()
    exec_id = str(uuid.uuid4())
    executions[exec_id] = {"run_name": None, "status": "RUNNING"}

    config = make_config()  # agents_yaml={}, tasks_yaml={}

    mock_engine = AsyncMock()
    mock_engine.run_execution = AsyncMock(return_value={})

    with (
        patch(
            "src.services.execution.kasal_service.EngineFactory.get_engine",
            new_callable=AsyncMock,
            return_value=mock_engine,
        ),
        patch(
            "src.services.execution.kasal_service.ExecutionStatusService.update_status",
            new_callable=AsyncMock,
        ),
    ):
        result = await svc.prepare_and_run_crew(exec_id, config, group_context=CTX)
        assert "execution_id" in result


@pytest.mark.asyncio
async def test_prepare_and_run_crew_hierarchical_process():
    svc = KasalExecutionService()
    exec_id = str(uuid.uuid4())
    executions[exec_id] = {"run_name": "Run", "status": "RUNNING"}

    config = make_config(
        inputs={"process": "hierarchical", "manager_llm": "gpt-4"},
        agents_yaml={"agent1": {"role": "Worker"}},
        tasks_yaml={"task1": {"description": "task"}},
    )

    mock_engine = AsyncMock()
    mock_engine.run_execution = AsyncMock(return_value={})

    mock_agent_svc = AsyncMock()
    mock_agent_svc.find_by_name = AsyncMock(return_value=None)
    mock_agent_svc.get = AsyncMock(return_value=None)

    mock_task_svc = AsyncMock()
    mock_task_svc.find_by_name = AsyncMock(return_value=None)
    mock_task_svc.get = AsyncMock(return_value=None)

    mock_session = AsyncMock()
    mock_session.__aenter__ = AsyncMock(return_value=mock_session)
    mock_session.__aexit__ = AsyncMock(return_value=None)

    with (
        patch(
            "src.services.execution.kasal_service.EngineFactory.get_engine",
            new_callable=AsyncMock,
            return_value=mock_engine,
        ),
        patch(
            "src.services.execution.kasal_service.routed_scoped_session",
            return_value=mock_session,
        ),
        patch(
            "src.services.execution.kasal_service.AgentService",
            return_value=mock_agent_svc,
        ),
        patch(
            "src.services.execution.kasal_service.TaskService",
            return_value=mock_task_svc,
        ),
        patch(
            "src.services.execution.kasal_service.ExecutionStatusService.update_status",
            new_callable=AsyncMock,
        ),
    ):
        result = await svc.prepare_and_run_crew(exec_id, config, group_context=CTX)
        assert "execution_id" in result


@pytest.mark.asyncio
async def test_prepare_and_run_crew_planning_llm():
    svc = KasalExecutionService()
    exec_id = str(uuid.uuid4())
    executions[exec_id] = {"run_name": "Run", "status": "RUNNING"}

    config = make_config(
        inputs={"planning_llm": "claude-3", "reasoning_llm": "gpt-4"},
        agents_yaml={"agent1": {"role": "Worker"}},
        tasks_yaml={"task1": {"description": "task"}},
    )

    mock_engine = AsyncMock()
    mock_engine.run_execution = AsyncMock(return_value={})

    mock_agent_svc = AsyncMock()
    mock_agent_svc.find_by_name = AsyncMock(return_value=None)
    mock_agent_svc.get = AsyncMock(return_value=None)

    mock_task_svc = AsyncMock()
    mock_task_svc.find_by_name = AsyncMock(return_value=None)
    mock_task_svc.get = AsyncMock(return_value=None)

    mock_session = AsyncMock()
    mock_session.__aenter__ = AsyncMock(return_value=mock_session)
    mock_session.__aexit__ = AsyncMock(return_value=None)

    with (
        patch(
            "src.services.execution.kasal_service.EngineFactory.get_engine",
            new_callable=AsyncMock,
            return_value=mock_engine,
        ),
        patch(
            "src.services.execution.kasal_service.routed_scoped_session",
            return_value=mock_session,
        ),
        patch(
            "src.services.execution.kasal_service.AgentService",
            return_value=mock_agent_svc,
        ),
        patch(
            "src.services.execution.kasal_service.TaskService",
            return_value=mock_task_svc,
        ),
        patch(
            "src.services.execution.kasal_service.ExecutionStatusService.update_status",
            new_callable=AsyncMock,
        ),
    ):
        result = await svc.prepare_and_run_crew(exec_id, config, group_context=CTX)
        assert "execution_id" in result


@pytest.mark.asyncio
async def test_prepare_and_run_crew_with_group_context():
    svc = KasalExecutionService()
    exec_id = str(uuid.uuid4())
    executions[exec_id] = {"run_name": "Run", "status": "RUNNING"}

    config = make_config(
        agents_yaml={"agent1": {"role": "Worker"}},
        tasks_yaml={"task1": {"description": "task"}},
    )
    group_ctx = make_group_context()

    mock_engine = AsyncMock()
    mock_engine.run_execution = AsyncMock(return_value={})

    mock_agent_svc = AsyncMock()
    mock_agent_svc.find_by_name = AsyncMock(return_value=None)
    mock_agent_svc.get = AsyncMock(return_value=None)

    mock_task_svc = AsyncMock()
    mock_task_svc.find_by_name = AsyncMock(return_value=None)
    mock_task_svc.get = AsyncMock(return_value=None)

    mock_session = AsyncMock()
    mock_session.__aenter__ = AsyncMock(return_value=mock_session)
    mock_session.__aexit__ = AsyncMock(return_value=None)

    with (
        patch(
            "src.services.execution.kasal_service.EngineFactory.get_engine",
            new_callable=AsyncMock,
            return_value=mock_engine,
        ),
        patch(
            "src.services.execution.kasal_service.routed_scoped_session",
            return_value=mock_session,
        ),
        patch(
            "src.services.execution.kasal_service.AgentService",
            return_value=mock_agent_svc,
        ),
        patch(
            "src.services.execution.kasal_service.TaskService",
            return_value=mock_task_svc,
        ),
        patch(
            "src.services.execution.kasal_service.ExecutionStatusService.update_status",
            new_callable=AsyncMock,
        ),
    ):
        result = await svc.prepare_and_run_crew(
            exec_id, config, group_context=group_ctx
        )
        assert result["execution_id"] == exec_id


@pytest.mark.asyncio
async def test_prepare_and_run_crew_exception_path():
    svc = KasalExecutionService()
    exec_id = str(uuid.uuid4())
    executions[exec_id] = {"run_name": "Run", "status": "RUNNING"}

    config = make_config()

    with (
        patch(
            "src.services.execution.kasal_service.EngineFactory.get_engine",
            new_callable=AsyncMock,
            side_effect=RuntimeError("engine crash"),
        ),
        patch(
            "src.services.execution.kasal_service.ExecutionStatusService.update_status",
            new_callable=AsyncMock,
        ),
    ):
        with pytest.raises(RuntimeError, match="engine crash"):
            await svc.prepare_and_run_crew(exec_id, config, group_context=CTX)


@pytest.mark.asyncio
async def test_prepare_and_run_crew_agents_yaml_db_exception_fallback():
    """Test fallback when DB fetch fails for agents_yaml."""
    svc = KasalExecutionService()
    exec_id = str(uuid.uuid4())
    executions[exec_id] = {"run_name": "Run", "status": "RUNNING"}

    config = make_config(
        agents_yaml={"agent_1": {"role": "Worker"}},
    )

    mock_engine = AsyncMock()
    mock_engine.run_execution = AsyncMock(return_value={})

    # Make routed_scoped_session raise to hit the except block for agents
    mock_session = AsyncMock()
    mock_session.__aenter__ = AsyncMock(side_effect=RuntimeError("DB down"))
    mock_session.__aexit__ = AsyncMock(return_value=None)

    with (
        patch(
            "src.services.execution.kasal_service.EngineFactory.get_engine",
            new_callable=AsyncMock,
            return_value=mock_engine,
        ),
        patch(
            "src.services.execution.kasal_service.routed_scoped_session",
            return_value=mock_session,
        ),
        patch(
            "src.services.execution.kasal_service.ExecutionStatusService.update_status",
            new_callable=AsyncMock,
        ),
    ):
        result = await svc.prepare_and_run_crew(exec_id, config, group_context=CTX)
        assert result["execution_id"] == exec_id


@pytest.mark.asyncio
async def test_prepare_and_run_crew_tasks_yaml_db_exception_fallback():
    """A failed database read for tasks_yaml keeps the YAML tasks, each with its id."""
    svc = KasalExecutionService()
    exec_id = str(uuid.uuid4())
    executions[exec_id] = {"run_name": "Run", "status": "RUNNING"}

    config = make_config(tasks_yaml={"task_1": {"description": "do stuff"}})

    mock_engine = AsyncMock()
    mock_engine.run_execution = AsyncMock(return_value={})

    mock_session = AsyncMock()
    mock_session.__aenter__ = AsyncMock(side_effect=RuntimeError("DB down"))
    mock_session.__aexit__ = AsyncMock(return_value=None)

    with (
        patch(
            "src.services.execution.kasal_service.EngineFactory.get_engine",
            new_callable=AsyncMock,
            return_value=mock_engine,
        ),
        patch(
            "src.services.execution.kasal_service.routed_scoped_session",
            return_value=mock_session,
        ),
        patch(
            "src.services.execution.kasal_service.ExecutionStatusService.update_status",
            new_callable=AsyncMock,
        ),
    ):
        result = await svc.prepare_and_run_crew(exec_id, config, group_context=CTX)

    assert result["execution_id"] == exec_id
    mock_session.__aenter__.assert_awaited_once()
    execution_config = mock_engine.run_execution.call_args[0][1]
    assert execution_config["tasks"] == [{"description": "do stuff", "id": "task_1"}]


@pytest.mark.asyncio
async def test_prepare_engine_returns_engine():
    svc = KasalExecutionService()
    config = make_config()

    mock_engine = AsyncMock()

    with patch(
        "src.services.execution.kasal_service.EngineFactory.get_engine",
        new_callable=AsyncMock,
        return_value=mock_engine,
    ):
        engine = await svc._prepare_engine(config)
        assert engine is mock_engine


@pytest.mark.asyncio
async def test_prepare_engine_none_raises():
    svc = KasalExecutionService()
    config = make_config()

    with patch(
        "src.services.execution.kasal_service.EngineFactory.get_engine",
        new_callable=AsyncMock,
        return_value=None,
    ):
        with pytest.raises(ValueError, match="Failed to initialize"):
            await svc._prepare_engine(config)


@pytest.mark.asyncio
async def test_run_crew_execution_creates_task():
    svc = KasalExecutionService()
    exec_id = str(uuid.uuid4())
    config = make_config()

    with patch.object(svc, "prepare_and_run_crew", new_callable=AsyncMock) as mock_run:
        mock_run.return_value = {"execution_id": exec_id, "status": "RUNNING"}
        result = await svc.run_crew_execution(exec_id, config)

    assert result["execution_id"] == exec_id
    assert result["status"] == ExecutionStatus.RUNNING.value
    assert exec_id in executions
