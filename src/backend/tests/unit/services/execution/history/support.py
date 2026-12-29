"""Builders shared by the ExecutionHistoryService suites: rows, a service, and the deletion-service patch."""

import contextlib
import uuid
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch


def make_run(job_id=None, **kwargs):
    """Build a mock ExecutionHistory row using SimpleNamespace."""
    _id = kwargs.get("id", 1)
    _job_id = job_id or str(uuid.uuid4())
    _status = kwargs.get("status", "completed")
    _result = kwargs.get("result", {"content": "ok"})
    _inputs = kwargs.get("inputs", {})
    _created_at = datetime.utcnow()
    _group_id = kwargs.get("group_id", "g1")

    run = SimpleNamespace(
        id=_id,
        job_id=_job_id,
        status=_status,
        result=_result,
        inputs=_inputs,
        created_at=_created_at,
        group_id=_group_id,
    )
    return run


def make_log(id=1, execution_id="exec-1", content="log content", timestamp=None):
    return SimpleNamespace(
        id=id,
        execution_id=execution_id,
        content=content,
        timestamp=timestamp or datetime.utcnow(),
    )


def make_service(session=None, history_repo=None, logs_repo=None):
    from src.services.execution.history import ExecutionHistoryService

    s = session or AsyncMock()
    h = history_repo or AsyncMock()
    item_value = logs_repo or AsyncMock()
    return ExecutionHistoryService(
        session=s, execution_history_repository=h, execution_logs_repository=item_value
    )


@contextlib.contextmanager
def patch_deletion_services(mock_trace_svc, mock_logs_svc):
    """Replace the trace and logs services the deletion paths construct.

    They are imported inside the methods, ``from src.services.trace import
    ExecutionTraceService`` and ``from src.services.execution.logs.writer import
    ExecutionLogsService``, so each is patched where that import reads it: the
    ``src.services.trace`` package, not the ``service`` module it re-exports.
    """
    with (
        patch("src.services.trace.ExecutionTraceService", lambda s: mock_trace_svc),
        patch(
            "src.services.execution.logs.writer.ExecutionLogsService",
            lambda s: mock_logs_svc,
        ),
    ):
        yield
