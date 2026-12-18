from types import SimpleNamespace

import pytest

from src.services.execution.status import ExecutionStatusService as Svc


@pytest.mark.asyncio
async def test_update_status_invalid_job_id_returns_false():
    ok = await Svc.update_status(job_id=None, status="RUNNING", message="m")
    assert ok is False


@pytest.mark.asyncio
async def test_update_status_not_found_returns_false(monkeypatch):
    # Patch ExecutionRepository in the module to a fake that returns None
    from src.services.execution import status as module

    class FakeRepo:
        def __init__(self, session):
            self.session = session

        async def get_execution_by_job_id(self, job_id: str):
            return None

    async def fake_exec(op):
        # Execute the provided operation with a fake session
        return await op(
            SimpleNamespace(
                flush=lambda: None, commit=lambda: None, rollback=lambda: None
            )
        )

    monkeypatch.setattr(module, "ExecutionRepository", FakeRepo, raising=True)
    monkeypatch.setattr(module, "execute_db_operation_smart", fake_exec, raising=True)

    ok = await Svc.update_status(job_id="jid", status="RUNNING", message="m")
    assert ok is False


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status, stored_error",
    [
        # A finished run's success text is not an error (it used to be stored
        # as one: "CrewAI execution completed successfully").
        ("COMPLETED", None),
        ("FAILED", "done"),
        # A non-terminal message ("Queued: ...") still rides in the column.
        ("PENDING", "done"),
    ],
)
async def test_update_status_success_with_result_and_terminal_status(
    monkeypatch, status, stored_error
):
    from src.services.execution import status as module

    updated_calls = {}

    class Record(SimpleNamespace):
        id: int = 42

    class FakeRepo:
        def __init__(self, session):
            self.session = session

        async def get_execution_by_job_id(self, job_id: str):
            return Record(id=42)

        async def update_execution(self, execution_id: int, data: dict):
            # capture call
            updated_calls["args"] = (execution_id, data)
            return True

    class FakeSession(SimpleNamespace):
        async def flush(self):
            return None

        async def commit(self):
            return None

        async def rollback(self):
            return None

    async def fake_exec(op):
        return await op(FakeSession())

    monkeypatch.setattr(module, "ExecutionRepository", FakeRepo, raising=True)
    monkeypatch.setattr(module, "execute_db_operation_smart", fake_exec, raising=True)

    ok = await Svc.update_status(
        job_id="jid", status=status, message="done", result={"x": 1}
    )
    assert ok is True
    # Verify we passed the integer id and included result and completed_at
    eid, data = updated_calls["args"]
    assert eid == 42
    assert data["status"] == status
    assert data["error"] == stored_error
    assert data["result"] == {"x": 1}
    assert ("completed_at" in data) is (status != "PENDING")


@pytest.mark.asyncio
async def test_update_mlflow_trace_id_paths(monkeypatch):
    from src.services.execution import status as module

    class Record(SimpleNamespace):
        id: int = 7

    class FakeRepo:
        def __init__(self, session):
            self.session = session

        async def get_execution_by_job_id(self, job_id: str):
            return Record(id=7)

        async def update_execution(self, execution_id: int, data: dict):
            return True

    class FakeSession(SimpleNamespace):
        async def flush(self):
            return None

        async def commit(self):
            return None

        async def rollback(self):
            return None

    async def fake_exec(op):
        return await op(FakeSession())

    monkeypatch.setattr(module, "ExecutionRepository", FakeRepo, raising=True)
    # The run name is written on a private connection (test_shared_sqlite_connection_commit).
    monkeypatch.setattr(module, "_on_private_connection", fake_exec, raising=True)

    # Invalid args
    assert await Svc.update_mlflow_trace_id(job_id=None, trace_id="t1") is False
    assert await Svc.update_mlflow_trace_id(job_id="j1", trace_id=None) is False

    # Success path
    assert await Svc.update_mlflow_trace_id(job_id="j1", trace_id="t1") is True


@pytest.mark.asyncio
async def test_update_run_name_paths(monkeypatch):
    """update_run_name backs the deferred (off-critical-path) run naming:
    a targeted single-field update by job_id, resilient to bad input."""
    from src.services.execution import status as module

    captured = {}

    class FakeRepo:
        def __init__(self, session):
            self.session = session

        async def get_execution_by_job_id(self, job_id: str):
            return SimpleNamespace(id=11)

        async def update_execution(self, execution_id: int, data: dict):
            captured["args"] = (execution_id, data)
            return True

    class FakeSession(SimpleNamespace):
        async def flush(self):
            return None

        async def commit(self):
            return None

        async def rollback(self):
            return None

    async def fake_exec(op):
        return await op(FakeSession())

    monkeypatch.setattr(module, "ExecutionRepository", FakeRepo, raising=True)
    # The run name is written on a private connection (test_shared_sqlite_connection_commit).
    monkeypatch.setattr(module, "_on_private_connection", fake_exec, raising=True)

    # Invalid args
    assert await Svc.update_run_name(job_id=None, run_name="X") is False
    assert await Svc.update_run_name(job_id="j1", run_name="") is False

    # Success path — a targeted single-field update
    assert await Svc.update_run_name(job_id="j1", run_name="Renamed Run") is True
    eid, data = captured["args"]
    assert eid == 11
    assert data == {"run_name": "Renamed Run"}

    # Missing record returns False without raising
    class MissingRepo(FakeRepo):
        async def get_execution_by_job_id(self, job_id: str):
            return None

    monkeypatch.setattr(module, "ExecutionRepository", MissingRepo, raising=True)
    assert await Svc.update_run_name(job_id="j2", run_name="Name") is False


@pytest.mark.asyncio
async def test_update_mlflow_evaluation_run_id_paths(monkeypatch):
    from src.services.execution import status as module

    class Record(SimpleNamespace):
        id: int = 9

    class FakeRepo:
        def __init__(self, session):
            self.session = session

        async def get_execution_by_job_id(self, job_id: str):
            return Record(id=9)

        async def update_execution(self, execution_id: int, data: dict):
            return True

    class FakeSession(SimpleNamespace):
        async def commit(self):
            return None

    monkeypatch.setattr(module, "ExecutionRepository", FakeRepo, raising=True)

    ok = await Svc.update_mlflow_evaluation_run_id(
        FakeSession(), job_id="j1", evaluation_run_id="er1"
    )
    assert ok is True


# ---------------------------------------------------------------------------
# _broadcast_execution_created tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_broadcast_execution_created_builds_correct_event(monkeypatch):
    """Test that _broadcast_execution_created builds and broadcasts correct SSE event."""
    from src.services.execution import status as module

    captured = {}

    async def fake_broadcast(job_id, event):
        captured["job_id"] = job_id
        captured["event"] = event
        return 1

    monkeypatch.setattr(module.sse_manager, "broadcast_to_job", fake_broadcast)

    execution_data = {
        "job_id": "job-abc",
        "status": "RUNNING",
        "run_name": "my-run",
        "execution_type": "crew",
        "created_at": "2025-01-15T10:00:00",
        "group_id": "grp-1",
        # Legacy key: a pre-removal caller could still pass this. It must not be
        # echoed into the SSE payload — Kasal no longer models planning.
        "planning": True,
    }

    await Svc._broadcast_execution_created(execution_data)

    assert captured["job_id"] == "job-abc"
    event = captured["event"]
    assert event.event == "execution_update"
    assert event.id == "job-abc_created"
    assert event.data["job_id"] == "job-abc"
    assert event.data["status"] == "RUNNING"
    assert event.data["run_name"] == "my-run"
    assert event.data["execution_type"] == "crew"
    assert event.data["created_at"] == "2025-01-15T10:00:00"
    assert event.data["group_id"] == "grp-1"
    assert "planning" not in event.data
    assert "updated_at" in event.data


@pytest.mark.asyncio
async def test_broadcast_execution_created_handles_datetime_created_at(monkeypatch):
    """Test created_at as datetime object is converted via isoformat()."""
    from datetime import datetime as dt

    from src.services.execution import status as module

    captured = {}

    async def fake_broadcast(job_id, event):
        captured["event"] = event
        return 1

    monkeypatch.setattr(module.sse_manager, "broadcast_to_job", fake_broadcast)

    ts = dt(2025, 6, 1, 12, 30, 0)
    execution_data = {
        "job_id": "job-dt",
        "created_at": ts,
    }

    await Svc._broadcast_execution_created(execution_data)

    assert captured["event"].data["created_at"] == ts.isoformat()


@pytest.mark.asyncio
async def test_broadcast_execution_created_handles_missing_created_at(monkeypatch):
    """Test missing created_at falls back to now()."""
    from src.services.execution import status as module

    captured = {}

    async def fake_broadcast(job_id, event):
        captured["event"] = event
        return 1

    monkeypatch.setattr(module.sse_manager, "broadcast_to_job", fake_broadcast)

    execution_data = {
        "job_id": "job-no-ts",
        # created_at deliberately omitted
    }

    await Svc._broadcast_execution_created(execution_data)

    created_at = captured["event"].data["created_at"]
    # Should be an ISO-format string produced by datetime.now().isoformat()
    assert isinstance(created_at, str)
    assert "T" in created_at  # basic ISO-format check


@pytest.mark.asyncio
async def test_broadcast_execution_created_swallows_sse_errors(monkeypatch):
    """Test that SSE broadcast errors are caught and don't propagate."""
    from src.services.execution import status as module

    async def boom(job_id, event):
        raise RuntimeError("SSE connection lost")

    monkeypatch.setattr(module.sse_manager, "broadcast_to_job", boom)

    execution_data = {
        "job_id": "job-err",
        "created_at": "2025-01-01T00:00:00",
    }

    # Must not raise
    await Svc._broadcast_execution_created(execution_data)


# ---------------------------------------------------------------------------
# only_if_changed short-circuit (PERF-043): the RUNNING write at execution
# start is a no-op for API-created records (born RUNNING) but must still
# transition scheduler-created records (born "pending").
# ---------------------------------------------------------------------------


def _make_repo_and_session(current_status: str):
    calls = {}

    class Record(SimpleNamespace):
        pass

    class FakeRepo:
        def __init__(self, session):
            self.session = session

        async def get_execution_by_job_id(self, job_id: str):
            return Record(id=42, status=current_status, group_id="g1")

        async def update_execution(self, execution_id: int, data: dict):
            calls["args"] = (execution_id, data)
            return Record(
                id=42, status=data["status"], group_id="g1", completed_at=None
            )

    class FakeSession(SimpleNamespace):
        async def flush(self):
            calls.setdefault("flushed", True)

        async def commit(self):
            calls.setdefault("committed", True)

        async def rollback(self):
            calls.setdefault("rolled_back", True)

    return FakeRepo, FakeSession(), calls


@pytest.mark.asyncio
async def test_only_if_changed_skips_write_when_status_already_matches(monkeypatch):
    from src.services.execution import status as module

    FakeRepo, session, calls = _make_repo_and_session(current_status="RUNNING")
    monkeypatch.setattr(module, "ExecutionRepository", FakeRepo, raising=True)

    ok = await Svc.update_status(
        job_id="jid",
        status="RUNNING",
        message="m",
        session=session,
        only_if_changed=True,
    )

    assert ok is True
    assert "args" not in calls  # no UPDATE issued
    assert "committed" not in calls  # no commit issued


@pytest.mark.asyncio
async def test_only_if_changed_is_case_insensitive(monkeypatch):
    from src.services.execution import status as module

    FakeRepo, session, calls = _make_repo_and_session(current_status="running")
    monkeypatch.setattr(module, "ExecutionRepository", FakeRepo, raising=True)

    ok = await Svc.update_status(
        job_id="jid",
        status="RUNNING",
        message="m",
        session=session,
        only_if_changed=True,
    )

    assert ok is True
    assert "args" not in calls


@pytest.mark.asyncio
async def test_only_if_changed_still_writes_on_real_transition(monkeypatch):
    from src.services.execution import status as module

    FakeRepo, session, calls = _make_repo_and_session(current_status="pending")
    monkeypatch.setattr(module, "ExecutionRepository", FakeRepo, raising=True)

    ok = await Svc.update_status(
        job_id="jid",
        status="RUNNING",
        message="m",
        session=session,
        only_if_changed=True,
    )

    assert ok is True
    eid, data = calls["args"]
    assert eid == 42
    assert data["status"] == "RUNNING"
    assert calls.get("committed") is True


@pytest.mark.asyncio
async def test_default_behavior_still_writes_even_when_status_matches(monkeypatch):
    from src.services.execution import status as module

    FakeRepo, session, calls = _make_repo_and_session(current_status="RUNNING")
    monkeypatch.setattr(module, "ExecutionRepository", FakeRepo, raising=True)

    ok = await Svc.update_status(
        job_id="jid", status="RUNNING", message="m", session=session
    )

    assert ok is True
    assert "args" in calls  # default (only_if_changed=False) keeps writing


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "current",
    ["STOPPED", "STOPPING", "CANCELLED", "REJECTED", "FAILED", "WAITING_FOR_APPROVAL"],
)
async def test_finalization_preserves_existing_outcome_or_approval(current):
    from unittest.mock import AsyncMock, MagicMock, patch

    from src.services.execution import status as module

    repo = MagicMock()
    repo.get_execution_by_job_id = AsyncMock(
        return_value=SimpleNamespace(id=42, status=current)
    )
    repo.update_execution = AsyncMock()
    with patch.object(module, "ExecutionRepository", return_value=repo):
        # Nothing was written, so the result must say so: callers log "updated"
        # on True.
        assert (
            await Svc.update_status(
                "run",
                "COMPLETED",
                "late recovery",
                session=AsyncMock(),
                preserve_terminal=True,
            )
            is False
        )
    repo.update_execution.assert_not_awaited()
