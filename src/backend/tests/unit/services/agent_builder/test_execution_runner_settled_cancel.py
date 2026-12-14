"""A crew task cancelled after its crew already settled (shutdown teardown).

The uvicorn loop teardown cancels every in-flight task. When the crew had
already recorded COMPLETED, the cancelled task must neither terminate the
finished process nor log that it wrote CANCELLED.
"""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.agent_builder.execution_runner import run_crew_in_process
from src.services.execution.status import ExecutionStatusService

_EXECUTOR = "src.services.agent_builder.execution_runner.process_crew_executor"
_MINING = "src.services.recipes.mining.schedule_mining_after_run"


def _executor_cancelled_mid_run():
    executor = MagicMock()
    executor.run_crew_isolated = AsyncMock(side_effect=asyncio.CancelledError())
    executor.terminate_execution = AsyncMock(return_value=True)
    return executor


@pytest.mark.asyncio
async def test_settled_run_is_not_terminated_or_relabelled(caplog):
    executor = _executor_cancelled_mid_run()
    with (
        patch(_EXECUTOR, executor),
        patch(_MINING) as mining,
        patch.object(
            ExecutionStatusService, "update_status", AsyncMock(return_value=False)
        ),
        patch.object(
            ExecutionStatusService,
            "get_status",
            AsyncMock(return_value=SimpleNamespace(id=7, status="COMPLETED")),
        ),
    ):
        with caplog.at_level("INFO"):
            outcome = await run_crew_in_process(
                execution_id="settled-1", config={}, running_jobs={}
            )

    executor.terminate_execution.assert_not_awaited()
    assert outcome.status == "COMPLETED"
    assert outcome.persisted is True
    messages = [r.getMessage() for r in caplog.records]
    assert not any("Successfully updated status" in m for m in messages)
    assert any("already settled at COMPLETED" in m for m in messages)
    # Mining reads only runs this process wrote COMPLETED, as it did before.
    mining.assert_not_called()


@pytest.mark.asyncio
async def test_unsettled_cancel_still_terminates_and_writes_cancelled(caplog):
    executor = _executor_cancelled_mid_run()
    update = AsyncMock(return_value=True)
    with (
        patch(_EXECUTOR, executor),
        patch.object(ExecutionStatusService, "update_status", update),
        patch.object(
            ExecutionStatusService, "get_status", AsyncMock(return_value=None)
        ),
    ):
        with caplog.at_level("INFO"):
            outcome = await run_crew_in_process(
                execution_id="live-1", config={}, running_jobs={}
            )

    executor.terminate_execution.assert_awaited_once_with("live-1")
    assert outcome.status == "CANCELLED"
    assert outcome.persisted is True
    messages = [r.getMessage() for r in caplog.records]
    assert any(
        "Successfully updated status for live-1 to CANCELLED" in m for m in messages
    )
