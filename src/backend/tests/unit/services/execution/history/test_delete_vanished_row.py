"""A run deleted by someone else between the lookup and the delete.

The repository returns None when the row is already gone. The delete used to
index that empty result and raise ``KeyError`` instead of answering; it now
reports the counts it has, with 0 for the history rows.
"""

from contextlib import contextmanager
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from .support import make_run, make_service


@contextmanager
def _deletion_services():
    """The trace and log services the delete imports, deleting 2 and 3 rows."""
    trace_svc = MagicMock()
    trace_svc.repository.delete_by_job_id = AsyncMock(return_value=2)
    logs_svc = MagicMock()
    logs_svc.delete_by_execution_id = AsyncMock(return_value=3)
    with (
        patch("src.services.trace.ExecutionTraceService", return_value=trace_svc),
        patch(
            "src.services.execution.logs.writer.ExecutionLogsService",
            return_value=logs_svc,
        ),
    ):
        yield


@pytest.mark.asyncio
async def test_delete_execution_when_row_vanished_reports_zero_counts():
    svc = make_service()
    svc.history_repo.get_execution_by_id = AsyncMock(
        return_value=make_run(job_id="job-gone", id=7)
    )
    svc.history_repo.delete_execution = AsyncMock(return_value=None)

    with _deletion_services():
        result = await svc.delete_execution(7, group_ids=["group-1"])

    assert result is not None and result.success is True
    assert result.message == (
        "Deleted execution 7 (job_id: job-gone), 0 task statuses, "
        "0 error traces, 2 traces, and 3 logs."
    )


@pytest.mark.asyncio
async def test_delete_by_job_id_when_row_vanished_reports_zero_counts():
    svc = make_service()
    svc.history_repo.get_execution_by_job_id = AsyncMock(
        return_value=make_run(job_id="job-gone", id=9)
    )
    svc.history_repo.delete_execution_by_job_id = AsyncMock(return_value=None)

    with _deletion_services():
        result = await svc.delete_execution_by_job_id("job-gone", group_ids=["group-1"])

    assert result is not None and result.success is True
    assert result.message == (
        "Deleted execution 9 (job_id: job-gone), 0 task statuses, "
        "0 error traces, 2 traces, and 3 logs."
    )
