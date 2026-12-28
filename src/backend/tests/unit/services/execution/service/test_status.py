"""ExecutionService: reading a run, its status and status detail, and updating its status."""

import uuid
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.core.exceptions import KasalError
from src.schemas.execution import ExecutionStatus
from src.services.execution.service import ExecutionService

from .support import make_service, mock_exec_history_repo


class TestGetExecution:
    @pytest.mark.asyncio
    async def test_get_flow_execution_success(self):
        """Test kasal_execution_service.get_flow_execution delegation."""
        svc = make_service()
        svc.kasal_execution_service.get_flow_execution = AsyncMock(
            return_value={"id": 1}
        )
        result = await svc.kasal_execution_service.get_flow_execution(1)
        assert result == {"id": 1}

    def test_get_execution_static_returns_from_memory(self):
        """The static get_execution reads from in-memory dict."""
        ExecutionService.executions.clear()
        ExecutionService.executions["static-1"] = {"status": "running"}
        result = ExecutionService.get_execution("static-1")
        assert result["status"] == "running"
        ExecutionService.executions.clear()

    @pytest.mark.asyncio
    async def test_get_executions_by_flow_success(self):
        svc = make_service()
        fid = uuid.uuid4()
        svc.kasal_execution_service.get_flow_executions_by_flow = AsyncMock(
            return_value=[]
        )
        result = await svc.get_executions_by_flow(fid)
        assert result == []

    @pytest.mark.asyncio
    async def test_get_executions_by_flow_error(self):
        svc = make_service()
        svc.kasal_execution_service.get_flow_executions_by_flow = AsyncMock(
            side_effect=Exception("fail")
        )
        with pytest.raises(KasalError):
            await svc.get_executions_by_flow(uuid.uuid4())


class TestUpdateExecutionStatus:
    @pytest.mark.asyncio
    async def test_updates_status_successful(self):
        # _update_execution_status does a local import of ExecutionStatusService
        with patch(
            "src.services.execution.status.ExecutionStatusService.update_status",
            new=AsyncMock(return_value=True),
        ):
            await ExecutionService._update_execution_status("exec-1", "completed")
            # No exception means success

    @pytest.mark.asyncio
    async def test_cleans_up_memory_on_terminal_status(self):
        ExecutionService.executions["exec-term"] = {"status": "RUNNING"}
        with patch(
            "src.services.execution.status.ExecutionStatusService.update_status",
            new=AsyncMock(return_value=True),
        ):
            await ExecutionService._update_execution_status(
                "exec-term", ExecutionStatus.COMPLETED.value
            )
        assert "exec-term" not in ExecutionService.executions

    @pytest.mark.asyncio
    async def test_does_not_clean_up_on_non_terminal_status(self):
        ExecutionService.executions["exec-running"] = {"status": "RUNNING"}
        with patch(
            "src.services.execution.status.ExecutionStatusService.update_status",
            new=AsyncMock(return_value=True),
        ):
            await ExecutionService._update_execution_status("exec-running", "running")
        assert "exec-running" in ExecutionService.executions
        ExecutionService.executions.clear()

    @pytest.mark.asyncio
    async def test_handles_update_failure_gracefully(self):
        with patch(
            "src.services.execution.status.ExecutionStatusService.update_status",
            new=AsyncMock(return_value=False),
        ):
            # Should not raise even when update returns False
            await ExecutionService._update_execution_status("exec-x", "failed")

    @pytest.mark.asyncio
    async def test_handles_exception_gracefully(self):
        with patch(
            "src.services.execution.status.ExecutionStatusService.update_status",
            new=AsyncMock(side_effect=Exception("db error")),
        ):
            # Should not raise - errors are swallowed
            await ExecutionService._update_execution_status("exec-err", "failed")


class TestGetExecutionStatus:
    @pytest.mark.asyncio
    async def test_returns_none_when_no_session(self):
        svc = make_service()
        svc.session = None
        result = await svc.get_execution_status("exec-1")
        assert result is None

    @pytest.mark.asyncio
    async def test_returns_none_when_not_found(self):
        session = AsyncMock()
        svc = make_service(session=session)
        mock_repo = AsyncMock()
        mock_repo.get_execution_summary_by_job_id = AsyncMock(return_value=None)
        mock_repo_cls = MagicMock(return_value=mock_repo)
        with patch(
            "src.repositories.execution_history_repository.ExecutionHistoryRepository",
            mock_repo_cls,
        ):
            result = await svc.get_execution_status("exec-1")
        assert result is None

    @pytest.mark.asyncio
    async def test_returns_status_dict_when_found(self):
        session = AsyncMock()
        svc = make_service(session=session)
        fake_exec = SimpleNamespace(
            status="COMPLETED",
            created_at=datetime(2024, 1, 1),
            completed_at=datetime(2024, 1, 2),
            result={"output": "done"},
            run_name="run-1",
            error=None,
            execution_type="crew",
            mlflow_trace_id="trace-1",
            mlflow_experiment_name="exp-1",
            mlflow_evaluation_run_id="eval-1",
        )
        mock_repo = AsyncMock()
        # Slim probe answers the scalars; the terminal status triggers the
        # full-row fetch that supplies the result blob.
        mock_repo.get_execution_summary_by_job_id = AsyncMock(return_value=fake_exec)
        mock_repo.get_execution_by_job_id = AsyncMock(return_value=fake_exec)
        mock_repo_cls = MagicMock(return_value=mock_repo)
        with patch(
            "src.repositories.execution_history_repository.ExecutionHistoryRepository",
            mock_repo_cls,
        ):
            result = await svc.get_execution_status("exec-1")
        assert result["execution_id"] == "exec-1"
        assert result["status"] == "COMPLETED"
        assert result["mlflow_trace_id"] == "trace-1"
        assert result["result"] == {"output": "done"}

    @pytest.mark.asyncio
    async def test_in_flight_status_skips_the_result_blob_fetch(self):
        """Perf regression (W2.2): a RUNNING poll must answer from the slim
        scalar probe alone — never load the full row (result/inputs JSON)."""
        session = AsyncMock()
        svc = make_service(session=session)
        fake_summary = SimpleNamespace(
            status="RUNNING",
            created_at=datetime(2024, 1, 1),
            completed_at=None,
            run_name="run-1",
            error=None,
            execution_type="agent",
            mlflow_trace_id=None,
            mlflow_experiment_name=None,
            mlflow_evaluation_run_id=None,
        )
        mock_repo = AsyncMock()
        mock_repo.get_execution_summary_by_job_id = AsyncMock(return_value=fake_summary)
        mock_repo.get_execution_by_job_id = AsyncMock()
        mock_repo_cls = MagicMock(return_value=mock_repo)
        with patch(
            "src.repositories.execution_history_repository.ExecutionHistoryRepository",
            mock_repo_cls,
        ):
            result = await svc.get_execution_status("exec-1")
        assert result["status"] == "RUNNING"
        assert result["result"] is None
        assert result["run_name"] == "run-1"
        mock_repo.get_execution_by_job_id.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_returns_none_on_exception(self):
        session = AsyncMock()
        svc = make_service(session=session)
        mock_repo_cls = MagicMock(side_effect=Exception("DB down"))
        with patch(
            "src.repositories.execution_history_repository.ExecutionHistoryRepository",
            mock_repo_cls,
        ):
            result = await svc.get_execution_status("exec-1")
        assert result is None

    @pytest.mark.asyncio
    async def test_falls_back_to_in_memory_when_db_miss(self):
        """A just-created/in-flight run whose row isn't in the DB yet is served
        from the in-memory registry instead of 404ing."""
        session = AsyncMock()
        svc = make_service(session=session)
        ExecutionService.executions.clear()
        ExecutionService.executions["exec-1"] = {
            "execution_id": "exec-1",
            "status": "RUNNING",
            "created_at": datetime(2024, 1, 1),
            "run_name": "run-1",
            "group_id": "g1",
            "group_email": "u@e.com",
        }
        mock_repo = AsyncMock()
        mock_repo.get_execution_summary_by_job_id = AsyncMock(return_value=None)
        mock_repo_cls = MagicMock(return_value=mock_repo)
        try:
            with patch(
                "src.repositories.execution_history_repository.ExecutionHistoryRepository",
                mock_repo_cls,
            ):
                result = await svc.get_execution_status("exec-1", group_ids=["g1"])
        finally:
            ExecutionService.executions.clear()
        assert result is not None
        assert result["execution_id"] == "exec-1"
        assert result["status"] == "RUNNING"
        assert result["run_name"] == "run-1"

    @pytest.mark.asyncio
    async def test_in_memory_fallback_respects_group_scope(self):
        """The in-memory fallback must never reveal a run from another workspace:
        a group mismatch still resolves to None (404)."""
        session = AsyncMock()
        svc = make_service(session=session)
        ExecutionService.executions.clear()
        ExecutionService.executions["exec-1"] = {
            "execution_id": "exec-1",
            "status": "RUNNING",
            "created_at": datetime(2024, 1, 1),
            "run_name": "run-1",
            "group_id": "other-group",
            "group_email": "x@y.com",
        }
        mock_repo = AsyncMock()
        mock_repo.get_execution_summary_by_job_id = AsyncMock(return_value=None)
        mock_repo_cls = MagicMock(return_value=mock_repo)
        try:
            with patch(
                "src.repositories.execution_history_repository.ExecutionHistoryRepository",
                mock_repo_cls,
            ):
                result = await svc.get_execution_status("exec-1", group_ids=["g1"])
        finally:
            ExecutionService.executions.clear()
        assert result is None

    @pytest.mark.asyncio
    async def test_db_miss_with_no_in_memory_entry_returns_none(self):
        """Truly gone job (deleted / orphaned, not in memory) still returns None."""
        session = AsyncMock()
        svc = make_service(session=session)
        ExecutionService.executions.clear()
        mock_repo = AsyncMock()
        mock_repo.get_execution_summary_by_job_id = AsyncMock(return_value=None)
        mock_repo_cls = MagicMock(return_value=mock_repo)
        with patch(
            "src.repositories.execution_history_repository.ExecutionHistoryRepository",
            mock_repo_cls,
        ):
            result = await svc.get_execution_status("exec-1", group_ids=["g1"])
        assert result is None


class TestGetExecutionStatusDetail:
    @pytest.mark.asyncio
    async def test_returns_none_when_no_session(self):
        svc = make_service()
        svc.session = None
        result = await svc.get_execution_status_detail("exec-1")
        assert result is None

    @pytest.mark.asyncio
    async def test_returns_none_when_execution_not_found(self):
        session = AsyncMock()
        svc = make_service(session=session)
        mock_repo = AsyncMock()
        mock_repo.get_execution_by_job_id = AsyncMock(return_value=None)
        with mock_exec_history_repo(mock_repo):
            result = await svc.get_execution_status_detail("exec-1")
        assert result is None

    @pytest.mark.asyncio
    async def test_returns_detail_no_tasks(self):
        session = AsyncMock()
        svc = make_service(session=session)
        fake_exec = SimpleNamespace(
            status="COMPLETED",
            is_stopping=False,
            stopped_at=None,
            stop_reason=None,
        )
        mock_repo = AsyncMock()
        mock_repo.get_execution_by_job_id = AsyncMock(return_value=fake_exec)
        with mock_exec_history_repo(mock_repo):
            result = await svc.get_execution_status_detail("exec-1")
        assert result["status"] == "COMPLETED"
        assert result["progress"] is None

    @pytest.mark.asyncio
    async def test_returns_detail_with_tasks_running(self):
        session = AsyncMock()
        svc = make_service(session=session)
        fake_exec = SimpleNamespace(
            status="RUNNING",
            is_stopping=False,
            stopped_at=None,
            stop_reason=None,
        )

        task_running = SimpleNamespace(task_id="t1", status="running")
        task_completed = SimpleNamespace(task_id="t2", status="completed")

        mock_repo = AsyncMock()
        mock_repo.get_execution_by_job_id = AsyncMock(return_value=fake_exec)
        mock_repo.get_task_statuses_by_job_id = AsyncMock(
            return_value=[task_running, task_completed]
        )
        with mock_exec_history_repo(mock_repo):
            result = await svc.get_execution_status_detail("exec-1")
        assert result["status"] == "RUNNING"
        assert result["progress"]["total_tasks"] == 2
        assert result["progress"]["completed_tasks"] == 1
        assert result["progress"]["running_tasks"] == 1
        assert result["progress"]["current_task"] == "t1"

    @pytest.mark.asyncio
    async def test_returns_none_on_exception(self):
        session = AsyncMock()
        svc = make_service(session=session)
        mock_repo_cls = MagicMock(side_effect=Exception("error"))
        with patch(
            "src.repositories.execution_history_repository.ExecutionHistoryRepository",
            mock_repo_cls,
        ):
            result = await svc.get_execution_status_detail("exec-1")
        assert result is None


class TestTheStatusSaysWhichHarnessRanIt:
    """A finished run has always known what ran it and could not say so.

    `execution_history.harness` is stamped at creation and read back on every
    resume, but it reached no API response — so the only way to answer "which
    runtime ran this?" was to open the database.
    """

    @staticmethod
    def _row(**overrides):
        row = SimpleNamespace(
            status="COMPLETED",
            created_at=datetime(2024, 1, 1),
            completed_at=datetime(2024, 1, 2),
            result={"output": "done"},
            run_name="run-1",
            error=None,
            execution_type="crew",
            harness="crewai",
            mlflow_trace_id=None,
            mlflow_experiment_name=None,
            mlflow_evaluation_run_id=None,
        )
        for key, value in overrides.items():
            setattr(row, key, value)
        return row

    @staticmethod
    async def _status_for(row):
        svc = make_service(session=AsyncMock())
        mock_repo = AsyncMock()
        mock_repo.get_execution_summary_by_job_id = AsyncMock(return_value=row)
        mock_repo.get_execution_by_job_id = AsyncMock(return_value=row)
        with patch(
            "src.repositories.execution_history_repository.ExecutionHistoryRepository",
            MagicMock(return_value=mock_repo),
        ):
            return await svc.get_execution_status("exec-1")

    @pytest.mark.asyncio
    async def test_the_recorded_harness_is_returned(self):
        result = await self._status_for(self._row())
        assert result["harness"] == "crewai"

    @pytest.mark.asyncio
    async def test_a_row_without_the_column_still_reports_its_status(self):
        """The column arrives via the startup self-heal. A status read is on the
        hot path of every poll, so a row that predates it must still answer."""
        row = self._row()
        del row.harness

        result = await self._status_for(row)

        assert result["status"] == "COMPLETED"
        assert result["harness"] is None
