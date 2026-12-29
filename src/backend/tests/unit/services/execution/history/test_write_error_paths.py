"""ExecutionHistoryService write paths: deletion, checkpoint updates and update_result, with their database errors."""

from unittest.mock import AsyncMock, MagicMock

import pytest
from sqlalchemy.exc import SQLAlchemyError

from .support import make_run, make_service, patch_deletion_services


@pytest.mark.asyncio
async def test_delete_execution_not_found():
    svc = make_service()
    svc.history_repo.get_execution_by_id = AsyncMock(return_value=None)
    result = await svc.delete_execution(999, group_ids=["group-1"])
    assert result is None


@pytest.mark.asyncio
async def test_delete_execution_success():
    import src.services.execution.kasal_service as crewai_mod
    from src.services.execution.service import ExecutionService

    svc = make_service()
    run = make_run(job_id="job-123")
    svc.history_repo.get_execution_by_id = AsyncMock(return_value=run)
    svc.history_repo.delete_execution = AsyncMock(
        return_value={"task_status_count": 0, "error_trace_count": 0}
    )

    mock_trace_repo = AsyncMock()
    mock_trace_repo.delete_by_job_id = AsyncMock(return_value=0)
    mock_trace_svc = MagicMock()
    mock_trace_svc.repository = mock_trace_repo

    mock_logs_svc = AsyncMock()
    mock_logs_svc.delete_by_execution_id = AsyncMock(return_value=0)

    crewai_mod.executions.pop("job-123", None)
    ExecutionService.executions.pop("job-123", None)

    with patch_deletion_services(mock_trace_svc, mock_logs_svc):
        result = await svc.delete_execution(1, group_ids=["group-1"])

    assert result is not None
    assert result.success is True


@pytest.mark.asyncio
async def test_delete_execution_with_job_in_memory():
    import src.services.execution.kasal_service as crewai_mod
    from src.services.execution.service import ExecutionService

    svc = make_service()
    run = make_run(job_id="job-mem")
    svc.history_repo.get_execution_by_id = AsyncMock(return_value=run)
    svc.history_repo.delete_execution = AsyncMock(
        return_value={"task_status_count": 1, "error_trace_count": 0}
    )

    mock_trace_repo = AsyncMock()
    mock_trace_repo.delete_by_job_id = AsyncMock(return_value=1)
    mock_trace_svc = MagicMock()
    mock_trace_svc.repository = mock_trace_repo
    mock_logs_svc = AsyncMock()
    mock_logs_svc.delete_by_execution_id = AsyncMock(return_value=2)

    ExecutionService.executions["job-mem"] = {"status": "RUNNING"}
    crewai_mod.executions["job-mem"] = {"status": "RUNNING"}

    with patch_deletion_services(mock_trace_svc, mock_logs_svc):
        result = await svc.delete_execution(1, group_ids=["group-1"])

    assert result.success is True
    assert "job-mem" not in ExecutionService.executions
    assert "job-mem" not in crewai_mod.executions
    # The patched services did the work, not the real ones over a mock session.
    mock_trace_repo.delete_by_job_id.assert_awaited_once_with("job-mem")
    mock_logs_svc.delete_by_execution_id.assert_awaited_once_with("job-mem")
    assert "1 traces, and 2 logs" in result.message


@pytest.mark.asyncio
async def test_delete_execution_db_error():
    svc = make_service()
    svc.history_repo.get_execution_by_id = AsyncMock(side_effect=SQLAlchemyError("err"))
    with pytest.raises(SQLAlchemyError):
        await svc.delete_execution(1, group_ids=["group-1"])


@pytest.mark.asyncio
async def test_delete_execution_by_job_id_not_found():
    svc = make_service()
    svc.history_repo.get_execution_by_job_id = AsyncMock(return_value=None)
    result = await svc.delete_execution_by_job_id("no-such-job", group_ids=["group-1"])
    assert result is None


@pytest.mark.asyncio
async def test_delete_execution_by_job_id_success():
    import src.services.execution.kasal_service as crewai_mod
    from src.services.execution.service import ExecutionService

    svc = make_service()
    run = make_run(job_id="job-xyz", id=42)
    svc.history_repo.get_execution_by_job_id = AsyncMock(return_value=run)
    svc.history_repo.delete_execution_by_job_id = AsyncMock(
        return_value={"task_status_count": 0, "error_trace_count": 0}
    )

    mock_trace_repo = AsyncMock()
    mock_trace_repo.delete_by_job_id = AsyncMock(return_value=0)
    mock_trace_svc = MagicMock()
    mock_trace_svc.repository = mock_trace_repo
    mock_logs_svc = AsyncMock()
    mock_logs_svc.delete_by_execution_id = AsyncMock(return_value=0)

    crewai_mod.executions.pop("job-xyz", None)
    ExecutionService.executions.pop("job-xyz", None)

    with patch_deletion_services(mock_trace_svc, mock_logs_svc):
        result = await svc.delete_execution_by_job_id("job-xyz", group_ids=["group-1"])

    assert result is not None
    assert result.success is True


@pytest.mark.asyncio
async def test_delete_execution_by_job_id_with_memory_cleanup():
    import src.services.execution.kasal_service as crewai_mod
    from src.services.execution.service import ExecutionService

    svc = make_service()
    run = make_run(job_id="job-abc", id=10)
    svc.history_repo.get_execution_by_job_id = AsyncMock(return_value=run)
    svc.history_repo.delete_execution_by_job_id = AsyncMock(
        return_value={"task_status_count": 0, "error_trace_count": 0}
    )

    mock_trace_repo = AsyncMock()
    mock_trace_repo.delete_by_job_id = AsyncMock(return_value=0)
    mock_trace_svc = MagicMock()
    mock_trace_svc.repository = mock_trace_repo
    mock_logs_svc = AsyncMock()
    mock_logs_svc.delete_by_execution_id = AsyncMock(return_value=0)

    ExecutionService.executions["job-abc"] = {"status": "RUNNING"}
    crewai_mod.executions["job-abc"] = {"status": "RUNNING"}

    with patch_deletion_services(mock_trace_svc, mock_logs_svc):
        result = await svc.delete_execution_by_job_id("job-abc", group_ids=["group-1"])

    assert result.success is True
    assert "job-abc" not in ExecutionService.executions
    assert "job-abc" not in crewai_mod.executions


@pytest.mark.asyncio
async def test_delete_all_executions_no_group_is_refused():
    """No teamspace: refused before anything is deleted or forgotten."""
    import src.services.execution.kasal_service as crewai_mod
    from src.services.execution.service import ExecutionService

    session = AsyncMock()
    svc = make_service(session=session)
    mock_trace_svc = MagicMock()
    mock_trace_svc.repository = AsyncMock()
    mock_logs_svc = AsyncMock()

    ExecutionService.executions["test-no-group"] = {}
    crewai_mod.executions["test-no-group-2"] = {}
    try:
        with patch_deletion_services(mock_trace_svc, mock_logs_svc):
            with pytest.raises(ValueError, match="at least one teamspace"):
                await svc.delete_all_executions(group_ids=[])

        assert "test-no-group" in ExecutionService.executions
        assert "test-no-group-2" in crewai_mod.executions
        session.execute.assert_not_awaited()
        svc.history_repo.delete_all_executions.assert_not_awaited()
        mock_logs_svc.delete_by_execution_id.assert_not_awaited()
    finally:
        ExecutionService.executions.pop("test-no-group", None)
        crewai_mod.executions.pop("test-no-group-2", None)


@pytest.mark.asyncio
async def test_delete_all_executions_with_group_no_jobs():
    session = AsyncMock()
    svc = make_service(session=session)

    svc.history_repo.get_job_ids_for_groups = AsyncMock(return_value=[])

    mock_trace_svc = MagicMock()
    mock_trace_svc.repository = AsyncMock()
    mock_logs_svc = AsyncMock()

    with patch_deletion_services(mock_trace_svc, mock_logs_svc):
        result = await svc.delete_all_executions(group_ids=["g1"])

    assert result.success is True
    assert "No executions found" in result.message


@pytest.mark.asyncio
async def test_delete_all_executions_with_group_and_jobs():
    import src.services.execution.kasal_service as crewai_mod
    from src.services.execution.service import ExecutionService

    session = AsyncMock()
    svc = make_service(session=session)

    svc.history_repo.get_job_ids_for_groups = AsyncMock(
        return_value=["job-g1", "job-g2"]
    )

    mock_trace_repo = AsyncMock()
    mock_trace_repo.delete_by_job_id = AsyncMock(return_value=1)
    mock_trace_svc = MagicMock()
    mock_trace_svc.repository = mock_trace_repo

    mock_logs_svc = AsyncMock()
    mock_logs_svc.delete_by_execution_id = AsyncMock(return_value=2)

    svc.history_repo.delete_all_executions = AsyncMock(
        return_value={"run_count": 2, "task_status_count": 0, "error_trace_count": 0}
    )

    ExecutionService.executions["job-g1"] = {}
    crewai_mod.executions["job-g2"] = {}

    with patch_deletion_services(mock_trace_svc, mock_logs_svc):
        result = await svc.delete_all_executions(group_ids=["g1"])

    assert result.success is True
    assert "job-g1" not in ExecutionService.executions
    assert "job-g2" not in crewai_mod.executions
    assert [c.args for c in mock_trace_repo.delete_by_job_id.await_args_list] == [
        ("job-g1",),
        ("job-g2",),
    ]
    assert "4 logs, 2 traces" in result.message


@pytest.mark.asyncio
async def test_delete_all_executions_db_error():
    session = AsyncMock()
    svc = make_service(session=session)
    session.execute = AsyncMock(side_effect=SQLAlchemyError("err"))

    with pytest.raises(SQLAlchemyError):
        await svc.delete_all_executions(group_ids=["g1"])


@pytest.mark.asyncio
async def test_get_checkpoints_for_flow_success():
    svc = make_service()
    checkpoints = [make_run(), make_run()]
    svc.history_repo.get_checkpoints_for_flow = AsyncMock(return_value=checkpoints)
    result = await svc.get_checkpoints_for_flow(flow_id="flow-123", group_id="g1")
    assert len(result) == 2


@pytest.mark.asyncio
async def test_get_checkpoints_for_flow_db_error():
    svc = make_service()
    svc.history_repo.get_checkpoints_for_flow = AsyncMock(
        side_effect=SQLAlchemyError("err")
    )
    with pytest.raises(SQLAlchemyError):
        await svc.get_checkpoints_for_flow(flow_id="flow-123")


@pytest.mark.asyncio
async def test_get_checkpoints_for_flow_generic_error():
    svc = make_service()
    svc.history_repo.get_checkpoints_for_flow = AsyncMock(
        side_effect=RuntimeError("err")
    )
    with pytest.raises(RuntimeError):
        await svc.get_checkpoints_for_flow(flow_id="flow-123")


@pytest.mark.asyncio
async def test_expire_checkpoint_success():
    svc = make_service()
    svc.history_repo.update_checkpoint_status = AsyncMock(return_value=True)
    result = await svc.expire_checkpoint(1, group_id="g1")
    assert result is True


@pytest.mark.asyncio
async def test_expire_checkpoint_db_error():
    svc = make_service()
    svc.history_repo.update_checkpoint_status = AsyncMock(
        side_effect=SQLAlchemyError("err")
    )
    with pytest.raises(SQLAlchemyError):
        await svc.expire_checkpoint(1)


@pytest.mark.asyncio
async def test_expire_checkpoint_generic_error():
    svc = make_service()
    svc.history_repo.update_checkpoint_status = AsyncMock(
        side_effect=RuntimeError("err")
    )
    with pytest.raises(RuntimeError):
        await svc.expire_checkpoint(1)


@pytest.mark.asyncio
async def test_set_checkpoint_active_success():
    session = AsyncMock()
    svc = make_service(session=session)
    svc.history_repo.set_checkpoint_info = AsyncMock(return_value=True)
    session.commit = AsyncMock()

    result = await svc.set_checkpoint_active(1, "flow-uuid", checkpoint_method="step1")
    assert result is True
    session.commit.assert_awaited_once()


@pytest.mark.asyncio
async def test_set_checkpoint_active_db_error():
    session = AsyncMock()
    svc = make_service(session=session)
    svc.history_repo.set_checkpoint_info = AsyncMock(side_effect=SQLAlchemyError("err"))
    with pytest.raises(SQLAlchemyError):
        await svc.set_checkpoint_active(1, "flow-uuid")


@pytest.mark.asyncio
async def test_set_checkpoint_active_generic_error():
    session = AsyncMock()
    svc = make_service(session=session)
    svc.history_repo.set_checkpoint_info = AsyncMock(side_effect=RuntimeError("err"))
    with pytest.raises(RuntimeError):
        await svc.set_checkpoint_active(1, "flow-uuid")


# update_result stamps the waiting gate; that lookup is covered by test_gate_edits.py.
@pytest.fixture(autouse=True)
def _no_waiting_gate(monkeypatch):
    from src.services.execution.history import ExecutionHistoryService

    monkeypatch.setattr(
        ExecutionHistoryService, "_waiting_gate", AsyncMock(return_value=None)
    )


@pytest.mark.asyncio
async def test_update_result_success():
    svc = make_service()
    svc.history_repo.update_execution_result = AsyncMock(return_value=True)
    result = await svc.update_result("job-123", {"output": "done"})
    assert result["success"] is True
    assert result["job_id"] == "job-123"
    assert "updated_at" in result


@pytest.mark.asyncio
async def test_update_result_not_found():
    svc = make_service()
    svc.history_repo.update_execution_result = AsyncMock(return_value=False)
    result = await svc.update_result("job-missing", {})
    assert result["success"] is False


@pytest.mark.asyncio
async def test_update_result_with_group_ids():
    svc = make_service()
    svc.history_repo.update_execution_result = AsyncMock(return_value=True)
    result = await svc.update_result("job-123", {"data": "x"}, group_ids=["g1", "g2"])
    assert result["success"] is True


@pytest.mark.asyncio
async def test_update_result_db_error():
    svc = make_service()
    svc.history_repo.update_execution_result = AsyncMock(
        side_effect=SQLAlchemyError("err")
    )
    with pytest.raises(SQLAlchemyError):
        await svc.update_result("job-1", {})


@pytest.mark.asyncio
async def test_update_result_generic_error():
    svc = make_service()
    svc.history_repo.update_execution_result = AsyncMock(
        side_effect=RuntimeError("err")
    )
    with pytest.raises(RuntimeError):
        await svc.update_result("job-1", {})
