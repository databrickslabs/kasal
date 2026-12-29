"""Fake trace, execution and group-context objects for the ExecutionTraceService tests."""

from types import SimpleNamespace


def make_trace_obj(**overrides):
    """Create a SimpleNamespace that looks like an ExecutionTrace ORM object."""
    defaults = dict(
        id=1,
        run_id=10,
        job_id="job-abc-123",
        event_source="agent_1",
        event_context="task_1",
        event_type="task_started",
        output={"content": "hello"},
        trace_metadata=None,
        created_at=None,
        span_id=None,
        trace_id=None,
        parent_span_id=None,
        span_name=None,
        status_code=None,
        duration_ms=None,
        group_id=None,
        group_email=None,
    )
    defaults.update(overrides)
    return SimpleNamespace(**defaults)


def make_execution_obj(**overrides):
    """Create a SimpleNamespace that looks like an ExecutionHistory ORM object."""
    defaults = dict(
        id=10,
        job_id="job-abc-123",
        status="completed",
        group_id="grp-1",
    )
    defaults.update(overrides)
    return SimpleNamespace(**defaults)


def make_group_context(group_ids=None, email="test@example.com"):
    """Create a SimpleNamespace that looks like a GroupContext dataclass."""
    return SimpleNamespace(
        group_ids=group_ids or ["grp-1"],
        group_email=email,
    )
