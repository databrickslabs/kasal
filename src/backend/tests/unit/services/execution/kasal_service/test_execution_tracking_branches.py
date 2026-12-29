"""In-memory execution tracking branches: lookup, status updates, cancellation and status reads."""

import uuid
from datetime import datetime
from unittest.mock import AsyncMock, patch

import pytest

from src.models.execution_status import ExecutionStatus
from src.services.execution.kasal_service import KasalExecutionService, executions


def test_get_execution_found():
    exec_id = str(uuid.uuid4())
    executions[exec_id] = {"status": "RUNNING"}
    result = KasalExecutionService.get_execution(exec_id)
    assert result["status"] == "RUNNING"


def test_get_execution_not_found():
    result = KasalExecutionService.get_execution("no-such-id")
    assert result is None


def test_add_execution_to_memory():
    exec_id = str(uuid.uuid4())
    KasalExecutionService.add_execution_to_memory(exec_id, "PENDING", "My Run")
    assert exec_id in executions
    assert executions[exec_id]["status"] == "PENDING"
    assert executions[exec_id]["run_name"] == "My Run"


def test_add_execution_to_memory_with_timestamp():
    exec_id = str(uuid.uuid4())
    ts = datetime(2025, 1, 1)
    KasalExecutionService.add_execution_to_memory(
        exec_id, "RUNNING", "Run", created_at=ts
    )
    assert executions[exec_id]["created_at"] == ts


@pytest.mark.asyncio
async def test_update_execution_status_in_memory():
    svc = KasalExecutionService()
    exec_id = str(uuid.uuid4())
    executions[exec_id] = {"status": "RUNNING", "message": ""}

    with patch(
        "src.services.execution.kasal_service.ExecutionStatusService.update_status",
        new_callable=AsyncMock,
    ):
        await svc.update_execution_status(
            exec_id, ExecutionStatus.COMPLETED, "Done", result={"output": "results"}
        )

    assert exec_id not in executions  # terminal status cleans up


@pytest.mark.asyncio
async def test_update_execution_status_not_in_memory():
    svc = KasalExecutionService()
    exec_id = str(uuid.uuid4())
    # Ensure not in executions
    executions.pop(exec_id, None)

    with patch(
        "src.services.execution.kasal_service.ExecutionStatusService.update_status",
        new_callable=AsyncMock,
    ) as mock_update:
        await svc.update_execution_status(exec_id, ExecutionStatus.FAILED, "fail")

    mock_update.assert_awaited_once()


@pytest.mark.asyncio
async def test_update_execution_status_non_terminal():
    svc = KasalExecutionService()
    exec_id = str(uuid.uuid4())
    executions[exec_id] = {"status": "RUNNING"}

    with patch(
        "src.services.execution.kasal_service.ExecutionStatusService.update_status",
        new_callable=AsyncMock,
    ):
        await svc.update_execution_status(
            exec_id, ExecutionStatus.RUNNING, "still running"
        )

    # Non-terminal status should keep it in memory
    assert exec_id in executions
    executions.pop(exec_id, None)  # cleanup


@pytest.mark.asyncio
async def test_cancel_execution_not_in_memory():
    svc = KasalExecutionService()
    exec_id = str(uuid.uuid4())
    executions.pop(exec_id, None)

    result = await svc.cancel_execution(exec_id)
    assert result is False


@pytest.mark.asyncio
async def test_cancel_execution_engine_not_found():
    svc = KasalExecutionService()
    exec_id = str(uuid.uuid4())
    executions[exec_id] = {"status": "RUNNING"}

    with patch(
        "src.services.execution.kasal_service.EngineFactory.get_engine",
        new_callable=AsyncMock,
        return_value=None,
    ):
        result = await svc.cancel_execution(exec_id)

    assert result is False
    executions.pop(exec_id, None)


@pytest.mark.asyncio
async def test_cancel_execution_success():
    svc = KasalExecutionService()
    exec_id = str(uuid.uuid4())
    executions[exec_id] = {"status": "RUNNING"}

    mock_engine = AsyncMock()
    mock_engine.cancel_execution = AsyncMock(return_value=True)

    with patch(
        "src.services.execution.kasal_service.EngineFactory.get_engine",
        new_callable=AsyncMock,
        return_value=mock_engine,
    ):
        result = await svc.cancel_execution(exec_id)

    assert result is True
    executions.pop(exec_id, None)


@pytest.mark.asyncio
async def test_get_execution_status_from_memory_terminal():
    svc = KasalExecutionService()
    exec_id = str(uuid.uuid4())
    executions[exec_id] = {"status": ExecutionStatus.COMPLETED.value, "result": "done"}

    result = await svc.get_execution_status(exec_id)
    assert result["status"] == ExecutionStatus.COMPLETED.value
    executions.pop(exec_id, None)


@pytest.mark.asyncio
async def test_get_execution_status_from_memory_running_then_engine():
    svc = KasalExecutionService()
    exec_id = str(uuid.uuid4())
    executions[exec_id] = {"status": ExecutionStatus.RUNNING.value}

    mock_engine = AsyncMock()
    mock_engine.get_execution_status = AsyncMock(return_value={"status": "RUNNING"})

    with patch(
        "src.services.execution.kasal_service.EngineFactory.get_engine",
        new_callable=AsyncMock,
        return_value=mock_engine,
    ):
        result = await svc.get_execution_status(exec_id)

    assert result is not None
    executions.pop(exec_id, None)


@pytest.mark.asyncio
async def test_get_execution_status_engine_not_found():
    svc = KasalExecutionService()
    exec_id = str(uuid.uuid4())
    executions.pop(exec_id, None)

    with patch(
        "src.services.execution.kasal_service.EngineFactory.get_engine",
        new_callable=AsyncMock,
        return_value=None,
    ):
        result = await svc.get_execution_status(exec_id)

    assert result is None


@pytest.mark.asyncio
async def test_get_execution_status_not_in_memory():
    svc = KasalExecutionService()
    exec_id = str(uuid.uuid4())
    executions.pop(exec_id, None)

    mock_engine = AsyncMock()
    mock_engine.get_execution_status = AsyncMock(return_value={"status": "COMPLETED"})

    with patch(
        "src.services.execution.kasal_service.EngineFactory.get_engine",
        new_callable=AsyncMock,
        return_value=mock_engine,
    ):
        result = await svc.get_execution_status(exec_id)

    assert result["status"] == "COMPLETED"
