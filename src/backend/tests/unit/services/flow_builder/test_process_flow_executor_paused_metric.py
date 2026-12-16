"""The executor's metrics count a run paused at an approval gate as paused, not failed
(live round 3: a pipeline flow that stopped at its two gates ended "failed_executions: 2").
"""

from unittest.mock import AsyncMock, patch

import pytest

from tests.unit.services.flow_builder.test_process_flow_executor import (
    FakeContext,
    FakeProcess,
    _gc,
)


def _executor():
    from src.services.flow_builder.process_executor import ProcessFlowExecutor

    ctx = FakeContext(FakeProcess(pid=555))
    with patch(
        "src.services.flow_builder.process_executor.mp.get_context", return_value=ctx
    ):
        executor = ProcessFlowExecutor()
    executor._ctx = ctx
    return executor


async def _run(executor, result):
    with patch(
        "src.services.flow_builder.process_executor.collect_result",
        new=AsyncMock(return_value=[result]),
    ):
        with patch.object(executor, "_process_log_queue", new_callable=AsyncMock):
            return await executor.run_flow_isolated("e1", {"n": []}, _gc())


@pytest.mark.asyncio
async def test_a_gate_pause_is_counted_as_paused():
    executor = _executor()
    await _run(
        executor, {"status": "WAITING_FOR_APPROVAL", "paused_for_approval": True}
    )
    await _run(executor, {"status": "COMPLETED"})
    metrics = executor.get_metrics()
    assert metrics["paused_executions"] == 1
    assert metrics["completed_executions"] == 1
    assert metrics["failed_executions"] == 0


@pytest.mark.asyncio
async def test_a_failure_is_still_a_failure():
    executor = _executor()
    await _run(executor, {"status": "FAILED", "error": "x"})
    assert executor.get_metrics()["failed_executions"] == 1
    assert executor.get_metrics()["paused_executions"] == 0
