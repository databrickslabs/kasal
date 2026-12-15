"""persist_execution_outcome when a settled status already holds the row.

A crew that finished and recorded COMPLETED must not be re-labelled CANCELLED
by a late finalization. That write is superseded, not failed: it is not
retried and it is reported as superseded, so callers do not log a success
they did not achieve.
"""

from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from src.services.execution import finalization
from src.services.execution.finalization import (
    ExecutionOutcome,
    persist_execution_outcome,
    settled_status,
)
from src.services.execution.status import ExecutionStatusService


def _record(status):
    return SimpleNamespace(id=1, status=status)


@pytest.mark.asyncio
async def test_superseded_by_settled_status_is_not_retried():
    update = AsyncMock(return_value=False)
    get = AsyncMock(return_value=_record("COMPLETED"))
    with (
        patch.object(ExecutionStatusService, "update_status", update),
        patch.object(ExecutionStatusService, "get_status", get),
    ):
        outcome = await persist_execution_outcome(
            "run-1",
            ExecutionOutcome("CANCELLED", "CrewAI execution was cancelled"),
            max_attempts=3,
            retry_delay=0,
        )

    assert outcome.persisted is True
    assert outcome.superseded is True
    assert outcome.status == "COMPLETED"
    assert update.await_count == 1
    assert "run-1" not in finalization.pending_execution_ids()


@pytest.mark.asyncio
async def test_unsettled_row_is_retried_and_stays_pending():
    update = AsyncMock(return_value=False)
    get = AsyncMock(return_value=_record("RUNNING"))
    with (
        patch.object(ExecutionStatusService, "update_status", update),
        patch.object(ExecutionStatusService, "get_status", get),
    ):
        outcome = await persist_execution_outcome(
            "run-2",
            ExecutionOutcome("FAILED", "boom"),
            max_attempts=2,
            retry_delay=0,
        )

    assert outcome.persisted is False
    assert outcome.superseded is False
    assert update.await_count == 2
    assert "run-2" in finalization.pending_execution_ids()
    finalization._pending.pop("run-2", None)


@pytest.mark.asyncio
async def test_successful_write_is_not_superseded():
    update = AsyncMock(return_value=True)
    get = AsyncMock()
    with (
        patch.object(ExecutionStatusService, "update_status", update),
        patch.object(ExecutionStatusService, "get_status", get),
    ):
        outcome = await persist_execution_outcome(
            "run-3", ExecutionOutcome("COMPLETED", "ok"), retry_delay=0
        )

    assert outcome.persisted is True
    assert outcome.superseded is False
    get.assert_not_awaited()


@pytest.mark.asyncio
async def test_settled_status_none_when_row_unreadable():
    with patch.object(
        ExecutionStatusService, "get_status", AsyncMock(return_value=None)
    ):
        assert await settled_status("missing") is None


@pytest.mark.asyncio
async def test_settled_status_reports_only_preserved_statuses():
    with patch.object(
        ExecutionStatusService, "get_status", AsyncMock(return_value=_record("running"))
    ):
        assert await settled_status("run") is None
    with patch.object(
        ExecutionStatusService,
        "get_status",
        AsyncMock(return_value=_record("completed")),
    ):
        assert await settled_status("run") == "COMPLETED"
