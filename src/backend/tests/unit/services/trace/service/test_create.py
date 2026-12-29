"""Construction of ExecutionTraceService and trace creation."""

from unittest.mock import AsyncMock, patch

import pytest
from sqlalchemy.exc import SQLAlchemyError

from .support import make_trace_obj


# =========================================================================
# __init__ test
# =========================================================================
class TestInit:

    def test_service_initializes_repositories(self, mock_session):
        with (
            patch("src.services.trace.service.ExecutionTraceRepository") as mock_tr_cls,
            patch("src.services.execution.run_records.RunRecordService") as mock_hr_cls,
        ):
            from src.services.trace.service import ExecutionTraceService

            svc = ExecutionTraceService(mock_session)

            mock_tr_cls.assert_called_once_with(mock_session)
            mock_hr_cls.assert_called_once_with(mock_session)
            assert svc.session is mock_session


# =========================================================================
# create_trace
# =========================================================================
class TestCreateTrace:

    @pytest.mark.asyncio
    async def test_creates_trace_and_broadcasts_sse(self, service, mock_trace_repo):
        created = make_trace_obj(id=7, job_id="j1", event_type="task_started")
        mock_trace_repo.create = AsyncMock(return_value=created)

        with (
            patch("src.services.trace.service.sse_manager") as mock_sse,
            patch.dict("os.environ", {}, clear=False),
        ):
            mock_sse.get_statistics.return_value = {
                "total_connections": 1,
                "active_jobs": 1,
            }
            mock_sse.broadcast_to_job = AsyncMock(return_value=1)

            result = await service.create_trace(
                {"job_id": "j1", "event_type": "task_started"}
            )

            assert result.id == 7
            mock_sse.broadcast_to_job.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_forwards_verify_execution_exists_to_repository(
        self, service, mock_trace_repo
    ):
        """Perf (W1.3): batch writers verify the parent row once, then skip the
        per-event existence SELECT — the flag must reach the repository."""
        created = make_trace_obj(id=8, job_id="j1", event_type="tool_usage")
        mock_trace_repo.create = AsyncMock(return_value=created)

        with patch("src.services.trace.service.sse_manager") as mock_sse:
            mock_sse.broadcast_to_job = AsyncMock(return_value=0)
            await service.create_trace(
                {"job_id": "j1", "event_type": "tool_usage"},
                verify_execution_exists=False,
            )

        mock_trace_repo.create.assert_awaited_once_with(
            {"job_id": "j1", "event_type": "tool_usage"},
            verify_execution_exists=False,
        )

    @pytest.mark.asyncio
    async def test_skips_sse_in_subprocess_mode(self, service, mock_trace_repo):
        created = make_trace_obj(id=8, job_id="j1")
        mock_trace_repo.create = AsyncMock(return_value=created)

        with (
            patch("src.services.trace.service.sse_manager") as mock_sse,
            patch("src.core.process_role._ROLE", "crew"),
        ):
            # Pre-configure broadcast_to_job as AsyncMock so we can assert on it
            mock_sse.broadcast_to_job = AsyncMock()

            result = await service.create_trace({"job_id": "j1"})
            assert result.id == 8
            mock_sse.broadcast_to_job.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_sse_failure_does_not_fail_trace_creation(
        self, service, mock_trace_repo
    ):
        created = make_trace_obj(id=9, job_id="j1")
        mock_trace_repo.create = AsyncMock(return_value=created)

        with (
            patch("src.services.trace.service.sse_manager") as mock_sse,
            patch.dict("os.environ", {}, clear=False),
        ):
            mock_sse.get_statistics.return_value = {
                "total_connections": 0,
                "active_jobs": 0,
            }
            mock_sse.broadcast_to_job = AsyncMock(
                side_effect=RuntimeError("sse broken")
            )

            result = await service.create_trace({"job_id": "j1"})
            assert result.id == 9

    @pytest.mark.asyncio
    async def test_no_job_id_skips_sse(self, service, mock_trace_repo):
        created = make_trace_obj(id=10, job_id=None)
        mock_trace_repo.create = AsyncMock(return_value=created)

        with (
            patch("src.services.trace.service.sse_manager") as mock_sse,
            patch.dict("os.environ", {}, clear=False),
        ):
            # Pre-configure broadcast_to_job as AsyncMock so we can assert on it
            mock_sse.broadcast_to_job = AsyncMock()

            result = await service.create_trace({"event_type": "test"})
            assert result.id == 10
            mock_sse.broadcast_to_job.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_value_error_propagates(self, service, mock_trace_repo):
        mock_trace_repo.create = AsyncMock(
            side_effect=ValueError("Job xyz does not exist")
        )
        with pytest.raises(ValueError, match="Job xyz does not exist"):
            await service.create_trace({"job_id": "xyz"})

    @pytest.mark.asyncio
    async def test_sqlalchemy_error_propagates(self, service, mock_trace_repo):
        mock_trace_repo.create = AsyncMock(side_effect=SQLAlchemyError("db err"))
        with pytest.raises(SQLAlchemyError):
            await service.create_trace({"job_id": "j1"})

    @pytest.mark.asyncio
    async def test_generic_exception_propagates(self, service, mock_trace_repo):
        mock_trace_repo.create = AsyncMock(side_effect=RuntimeError("boom"))
        with pytest.raises(RuntimeError):
            await service.create_trace({"job_id": "j1"})

    @pytest.mark.asyncio
    async def test_default_event_type_unknown(self, service, mock_trace_repo):
        """When event_type not provided, it defaults to 'unknown' in the log."""
        created = make_trace_obj(id=11, job_id=None, event_type="unknown")
        mock_trace_repo.create = AsyncMock(return_value=created)

        with patch.dict("os.environ", {}, clear=False):
            result = await service.create_trace({})
            assert result is not None


# =========================================================================
# create_trace_with_group (removed)
# =========================================================================
def test_there_is_no_client_facing_create():
    """POST /traces/ was unused and is removed, with its service method.
    Runs write traces through create_trace."""
    from src.services.trace.service import ExecutionTraceService

    assert not hasattr(ExecutionTraceService, "create_trace_with_group")
    assert hasattr(ExecutionTraceService, "create_trace")
