"""An approved HITL gate relaunches its flow while the paused run still holds
its run slot.

The child publishes WAITING_FOR_APPROVAL and exits; its parent then drains the
event relay and the logs (seconds) before ``run_admission`` releases the slot.
The SDK approves the moment it sees the status, and the relaunch reuses the
execution id, so the relaunch was refused with ``DuplicateRunError`` and the
headless ``pipeline`` flow failed at its first gate. The UI hits the same race
when a user approves quickly. The relaunch must take the slot over instead.
"""

import asyncio
from unittest.mock import AsyncMock, patch

import pytest

from src.services.execution.run_admission import DuplicateRunError, RunAdmission
from src.services.flow_builder import process_executor as module
from src.utils.user_context import GroupContext


def _executor_with_gate():
    gate = RunAdmission(limit_provider=AsyncMock(return_value=4))
    executor = module.ProcessFlowExecutor()
    executor._run_admitted = AsyncMock(return_value={"status": "COMPLETED"})
    return executor, gate


def _no_queue_callbacks(_execution_id):
    return {}


@pytest.mark.asyncio
async def test_the_relaunch_waits_for_the_paused_run_and_then_runs():
    executor, gate = _executor_with_gate()
    await gate.acquire("exec-1", "flow")  # the paused run, still draining logs

    with (
        patch.object(module, "run_admission", gate),
        patch.object(module, "queue_status_callbacks", _no_queue_callbacks),
    ):
        relaunch = asyncio.create_task(
            executor.run_flow_isolated(
                execution_id="exec-1",
                flow_config={"resume_from_execution_id": "exec-1"},
                group_context=GroupContext(group_ids=["group-1"]),
            )
        )
        await asyncio.sleep(0.02)
        assert not relaunch.done()
        executor._run_admitted.assert_not_awaited()  # never two processes

        gate.release("exec-1")  # the paused run finishes its teardown
        result = await asyncio.wait_for(relaunch, 1.0)

    assert result == {"status": "COMPLETED"}
    executor._run_admitted.assert_awaited_once()
    assert gate.active_count == 0


@pytest.mark.asyncio
async def test_a_fresh_run_under_a_held_id_is_still_refused():
    executor, gate = _executor_with_gate()
    await gate.acquire("exec-1", "flow")

    with (
        patch.object(module, "run_admission", gate),
        patch.object(module, "queue_status_callbacks", _no_queue_callbacks),
    ):
        with pytest.raises(DuplicateRunError):
            await executor.run_flow_isolated(
                execution_id="exec-1",
                flow_config={},
                group_context=GroupContext(group_ids=["group-1"]),
            )
    executor._run_admitted.assert_not_awaited()
