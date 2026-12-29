"""run_light_agent_execution: delegation to the engine and the Lakebase bootstrap before it."""

import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.models.execution_status import ExecutionStatus
from src.services.execution.kasal_service import KasalExecutionService

from .support import make_config, make_group_context


@pytest.mark.asyncio
async def test_run_light_agent_execution_delegates_to_engine():
    """The service resolves the CrewAI engine and hands the light run off to
    engine.run_light_agent_execution — it does NOT execute CrewAI itself."""
    svc = KasalExecutionService()
    exec_id = f"light-{uuid.uuid4()}"
    config = make_config(
        agents_yaml={
            "agent_a1": {
                "id": "agent_a1",
                "role": "Assistant",
                "goal": "g",
                "backstory": "b",
                "tools": [],
                "tool_configs": {"k": 1},
            }
        },
        tasks_yaml={"task_t1": {"id": "task_t1", "description": "Answer: hello"}},
    )
    ctx = make_group_context(["g1"])

    engine = MagicMock()
    engine.run_light_agent_execution = AsyncMock(
        return_value={
            "execution_id": exec_id,
            "status": ExecutionStatus.COMPLETED.value,
        }
    )
    prepare_mock = AsyncMock(return_value=engine)

    with patch.object(svc, "_prepare_engine", prepare_mock):
        result = await svc.run_light_agent_execution(exec_id, config, group_context=ctx)

    assert result["status"] == ExecutionStatus.COMPLETED.value
    prepare_mock.assert_awaited_once_with(config)
    engine.run_light_agent_execution.assert_awaited_once_with(
        execution_id=exec_id, config=config, group_context=ctx, session=None
    )


@pytest.mark.asyncio
async def test_run_light_agent_activates_lakebase_when_not_active():
    svc = KasalExecutionService()
    mock_engine = SimpleNamespace(
        run_light_agent_execution=AsyncMock(
            return_value={"execution_id": "e1", "status": "completed"}
        )
    )
    svc._prepare_engine = AsyncMock(return_value=mock_engine)
    activate = AsyncMock(return_value=True)

    with (
        patch(
            "src.db.session.async_session_factory", SimpleNamespace(is_lakebase=False)
        ),
        patch("src.db.database_router.activate_lakebase_in_subprocess", activate),
    ):
        result = await svc.run_light_agent_execution(
            "e1", make_config(), group_context=None
        )

    activate.assert_awaited_once()
    mock_engine.run_light_agent_execution.assert_awaited_once()
    assert result["status"] == "completed"


@pytest.mark.asyncio
async def test_run_light_agent_skips_lakebase_when_already_active():
    svc = KasalExecutionService()
    mock_engine = SimpleNamespace(
        run_light_agent_execution=AsyncMock(return_value={"status": "completed"})
    )
    svc._prepare_engine = AsyncMock(return_value=mock_engine)
    activate = AsyncMock(return_value=True)

    with (
        patch(
            "src.db.session.async_session_factory", SimpleNamespace(is_lakebase=True)
        ),
        patch("src.db.database_router.activate_lakebase_in_subprocess", activate),
    ):
        await svc.run_light_agent_execution("e1", make_config(), group_context=None)

    activate.assert_not_awaited()
    mock_engine.run_light_agent_execution.assert_awaited_once()


@pytest.mark.asyncio
async def test_run_light_agent_lakebase_activation_failure_is_non_fatal():
    """A failing Lakebase activation must not block the run (best-effort)."""
    svc = KasalExecutionService()
    mock_engine = SimpleNamespace(
        run_light_agent_execution=AsyncMock(return_value={"status": "completed"})
    )
    svc._prepare_engine = AsyncMock(return_value=mock_engine)
    boom = AsyncMock(side_effect=RuntimeError("lakebase down"))

    with (
        patch(
            "src.db.session.async_session_factory", SimpleNamespace(is_lakebase=False)
        ),
        patch("src.db.database_router.activate_lakebase_in_subprocess", boom),
    ):
        result = await svc.run_light_agent_execution(
            "e1", make_config(), group_context=None
        )

    mock_engine.run_light_agent_execution.assert_awaited_once()
    assert result["status"] == "completed"
