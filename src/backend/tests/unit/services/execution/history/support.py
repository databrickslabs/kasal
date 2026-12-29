"""Builders shared by the ExecutionHistoryService suites: rows, a service, and the deletion-service patch."""

import contextlib
import uuid
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock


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
    """
    Patch ExecutionTraceService and ExecutionLogsService used inside
    the execution_history_service methods via local imports.
    """
    import src.services.execution.logs.writer as logs_mod
    import src.services.trace.service as trace_mod

    original_trace = trace_mod.ExecutionTraceService
    original_logs = logs_mod.ExecutionLogsService

    trace_mod.ExecutionTraceService = lambda s: mock_trace_svc
    logs_mod.ExecutionLogsService = lambda s: mock_logs_svc
    try:
        yield
    finally:
        trace_mod.ExecutionTraceService = original_trace
        logs_mod.ExecutionLogsService = original_logs
