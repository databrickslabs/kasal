"""log_failed_result: a process that fails after its run settled COMPLETED is no failure.

A crew announces COMPLETED ahead of its teardown. When the app shuts down then
(the SDK has seen COMPLETED and stops), the shutdown's SIGTERM ends the child
with exit code 1 before its result reaches the queue. The run stays COMPLETED,
so the parent must not log "Process execution failed" at ERROR.
"""

import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from src.services.execution.finalization import log_failed_result
from src.services.execution.status import ExecutionStatusService

FAILED = {
    "status": "FAILED",
    "error": "Process exited with code 1",
    "exit_code": 1,
    "traceback": "Traceback (most recent call last): ...",
}
LOG = logging.getLogger("test.finalization.failed")


def _stored(status):
    return AsyncMock(return_value=SimpleNamespace(id=1, status=status))


@pytest.mark.asyncio
async def test_after_a_settled_completed_run_it_is_a_warning(caplog):
    with patch.object(ExecutionStatusService, "get_status", _stored("COMPLETED")):
        with caplog.at_level(logging.INFO, logger=LOG.name):
            await log_failed_result("run-1", FAILED, LOG)

    assert [r.levelno for r in caplog.records] == [logging.WARNING]
    text = caplog.records[0].getMessage()
    assert "already COMPLETED" in text and "exit code 1" in text


@pytest.mark.asyncio
@pytest.mark.parametrize("stored", ["RUNNING", "FAILED"])
async def test_otherwise_it_is_an_error_with_the_traceback(caplog, stored):
    with patch.object(ExecutionStatusService, "get_status", _stored(stored)):
        with caplog.at_level(logging.INFO, logger=LOG.name):
            await log_failed_result("run-1", FAILED, LOG)

    assert [r.levelno for r in caplog.records] == [logging.ERROR, logging.ERROR]
    assert "Process execution failed for run-1: Process exited with code 1" in (
        caplog.records[0].getMessage()
    )
    assert "Traceback" in caplog.records[1].getMessage()
