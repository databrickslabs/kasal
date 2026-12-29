"""Reading traces by run id and by job id."""

from unittest.mock import AsyncMock

import pytest
from sqlalchemy.exc import SQLAlchemyError

from .support import make_execution_obj, make_group_context, make_trace_obj


# =========================================================================
# get_traces_by_run_id
# =========================================================================
class TestGetTracesByRunId:

    @pytest.mark.asyncio
    async def test_returns_response_when_execution_exists(
        self, service, mock_history_repo, mock_trace_repo
    ):
        execution = make_execution_obj()
        mock_history_repo.get_run_by_id = AsyncMock(return_value=execution)

        trace = make_trace_obj()
        mock_trace_repo.get_by_run_id = AsyncMock(return_value=[trace])

        ctx = make_group_context()
        result = await service.get_traces_by_run_id(
            group_context=ctx, run_id=10, limit=50, offset=0
        )

        assert result is not None
        assert result.run_id == 10
        assert len(result.traces) == 1
        mock_history_repo.get_run_by_id.assert_awaited_once_with(
            10, group_ids=["grp-1"]
        )

    @pytest.mark.asyncio
    async def test_returns_none_when_execution_not_found(
        self, service, mock_history_repo
    ):
        mock_history_repo.get_run_by_id = AsyncMock(return_value=None)

        ctx = make_group_context()
        result = await service.get_traces_by_run_id(group_context=ctx, run_id=999)
        assert result is None

    @pytest.mark.asyncio
    async def test_fills_missing_job_ids_on_traces(
        self, service, mock_history_repo, mock_trace_repo
    ):
        execution = make_execution_obj(job_id="job-xyz")
        mock_history_repo.get_run_by_id = AsyncMock(return_value=execution)

        trace_missing = make_trace_obj(job_id=None)
        trace_present = make_trace_obj(id=2, job_id="job-xyz")
        mock_trace_repo.get_by_run_id = AsyncMock(
            return_value=[trace_missing, trace_present]
        )

        ctx = make_group_context()
        result = await service.get_traces_by_run_id(group_context=ctx, run_id=10)

        assert result is not None
        # The service should have back-filled the missing job_id
        assert trace_missing.job_id == "job-xyz"

    @pytest.mark.asyncio
    async def test_no_group_context_passes_none_group_ids(
        self, service, mock_history_repo, mock_trace_repo
    ):
        execution = make_execution_obj()
        mock_history_repo.get_run_by_id = AsyncMock(return_value=execution)
        mock_trace_repo.get_by_run_id = AsyncMock(return_value=[])

        result = await service.get_traces_by_run_id(group_context=None, run_id=10)
        assert result is not None
        mock_history_repo.get_run_by_id.assert_awaited_once_with(10, group_ids=None)

    @pytest.mark.asyncio
    async def test_sqlalchemy_error_propagates(self, service, mock_history_repo):
        mock_history_repo.get_run_by_id = AsyncMock(
            side_effect=SQLAlchemyError("db boom")
        )
        with pytest.raises(SQLAlchemyError):
            await service.get_traces_by_run_id(group_context=None, run_id=10)

    @pytest.mark.asyncio
    async def test_generic_exception_propagates(self, service, mock_history_repo):
        mock_history_repo.get_run_by_id = AsyncMock(
            side_effect=RuntimeError("unexpected")
        )
        with pytest.raises(RuntimeError):
            await service.get_traces_by_run_id(group_context=None, run_id=10)

    @pytest.mark.asyncio
    async def test_all_traces_have_job_id_no_backfill(
        self, service, mock_history_repo, mock_trace_repo
    ):
        """When all traces already have job_id set, no backfill occurs."""
        execution = make_execution_obj(job_id="job-xyz")
        mock_history_repo.get_run_by_id = AsyncMock(return_value=execution)

        trace = make_trace_obj(job_id="job-xyz")
        mock_trace_repo.get_by_run_id = AsyncMock(return_value=[trace])

        ctx = make_group_context()
        result = await service.get_traces_by_run_id(group_context=ctx, run_id=10)
        assert result is not None
        assert trace.job_id == "job-xyz"

    @pytest.mark.asyncio
    async def test_empty_traces_list(self, service, mock_history_repo, mock_trace_repo):
        execution = make_execution_obj()
        mock_history_repo.get_run_by_id = AsyncMock(return_value=execution)
        mock_trace_repo.get_by_run_id = AsyncMock(return_value=[])

        result = await service.get_traces_by_run_id(group_context=None, run_id=10)
        assert result is not None
        assert len(result.traces) == 0


# =========================================================================
# get_traces_by_job_id
# =========================================================================
class TestGetTracesByJobId:

    @pytest.mark.asyncio
    async def test_returns_traces_found_by_job_id(
        self, service, mock_history_repo, mock_trace_repo
    ):
        execution = make_execution_obj(id=10)
        mock_history_repo.get_run_summary_by_job_id = AsyncMock(return_value=execution)

        trace = make_trace_obj()
        mock_trace_repo.get_by_job_id = AsyncMock(return_value=[trace])

        ctx = make_group_context()
        result = await service.get_traces_by_job_id(
            group_context=ctx, job_id="job-abc-123"
        )

        assert result is not None
        assert result.job_id == "job-abc-123"
        assert len(result.traces) == 1

    @pytest.mark.asyncio
    async def test_falls_back_to_run_id_when_no_direct_traces(
        self, service, mock_history_repo, mock_trace_repo
    ):
        execution = make_execution_obj(id=10)
        mock_history_repo.get_run_summary_by_job_id = AsyncMock(return_value=execution)

        # First call (get_by_job_id) returns empty, second (get_by_run_id) returns data
        mock_trace_repo.get_by_job_id = AsyncMock(return_value=[])
        fallback_trace = make_trace_obj(job_id=None)
        mock_trace_repo.get_by_run_id = AsyncMock(return_value=[fallback_trace])

        result = await service.get_traces_by_job_id(
            group_context=None, job_id="job-abc-123"
        )

        assert result is not None
        assert len(result.traces) == 1
        # job_id should have been backfilled
        assert fallback_trace.job_id == "job-abc-123"

    @pytest.mark.asyncio
    async def test_since_id_cursor_is_forwarded_to_repository(
        self, service, mock_history_repo, mock_trace_repo
    ):
        """Perf regression (W2.1): pollers pass since_id so each poll reads only
        NEW traces instead of re-reading the run's whole trace set."""
        execution = make_execution_obj(id=10)
        mock_history_repo.get_run_summary_by_job_id = AsyncMock(return_value=execution)
        mock_trace_repo.get_by_job_id = AsyncMock(return_value=[make_trace_obj()])

        result = await service.get_traces_by_job_id(
            group_context=make_group_context(),
            job_id="job-abc-123",
            limit=50,
            offset=0,
            since_id=41,
        )

        assert result is not None
        mock_trace_repo.get_by_job_id.assert_awaited_once_with(
            "job-abc-123", 50, 0, 41, None
        )

    @pytest.mark.asyncio
    async def test_event_type_prefix_is_forwarded_and_skips_run_id_fallback(
        self, service, mock_history_repo, mock_trace_repo
    ):
        """The memory views ask for a run's memory_* rows only. An empty
        answer is a true one ("this run has no memory rows"); the legacy
        run_id fallback cannot apply the filter and must not fire."""
        execution = make_execution_obj(id=10)
        mock_history_repo.get_run_summary_by_job_id = AsyncMock(return_value=execution)
        mock_trace_repo.get_by_job_id = AsyncMock(return_value=[])
        mock_trace_repo.get_by_run_id = AsyncMock(return_value=[make_trace_obj()])

        result = await service.get_traces_by_job_id(
            group_context=None,
            job_id="job-abc-123",
            limit=15000,
            event_type_prefix="memory_",
        )

        mock_trace_repo.get_by_job_id.assert_awaited_once_with(
            "job-abc-123", 15000, 0, 0, "memory_"
        )
        assert result is not None
        assert len(result.traces) == 0
        mock_trace_repo.get_by_run_id.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_since_id_empty_result_skips_run_id_fallback(
        self, service, mock_history_repo, mock_trace_repo
    ):
        """With a cursor, 'no new traces' is the NORMAL poll result — the
        legacy run_id fallback query must not fire on every empty tick."""
        execution = make_execution_obj(id=10)
        mock_history_repo.get_run_summary_by_job_id = AsyncMock(return_value=execution)
        mock_trace_repo.get_by_job_id = AsyncMock(return_value=[])
        mock_trace_repo.get_by_run_id = AsyncMock(return_value=[])

        result = await service.get_traces_by_job_id(
            group_context=None,
            job_id="job-abc-123",
            since_id=99,
        )

        assert result is not None
        assert len(result.traces) == 0
        mock_trace_repo.get_by_run_id.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_returns_none_when_execution_not_found_at_all(
        self, service, mock_history_repo
    ):
        """Execution not found even without group filter."""
        mock_history_repo.get_run_summary_by_job_id = AsyncMock(return_value=None)

        result = await service.get_traces_by_job_id(
            group_context=make_group_context(), job_id="missing"
        )
        assert result is None

    @pytest.mark.asyncio
    async def test_state_events_returns_masked_items_for_authorized_job(
        self, service, mock_history_repo, mock_trace_repo
    ):
        """Perf (W2.4): the states endpoints fetch only lifecycle events."""
        execution = make_execution_obj(id=10)
        mock_history_repo.get_run_summary_by_job_id = AsyncMock(return_value=execution)
        mock_trace_repo.get_state_events_by_job_id = AsyncMock(
            return_value=[make_trace_obj(event_type="task_started")]
        )

        result = await service.get_state_events_by_job_id(
            group_context=make_group_context(),
            job_id="job-abc-123",
            event_types=["task_started", "task_completed"],
        )

        assert result is not None and len(result) == 1
        mock_trace_repo.get_state_events_by_job_id.assert_awaited_once_with(
            "job-abc-123", ["task_started", "task_completed"]
        )

    @pytest.mark.asyncio
    async def test_state_events_returns_none_when_unauthorized(
        self, service, mock_history_repo
    ):
        mock_history_repo.get_run_summary_by_job_id = AsyncMock(return_value=None)

        result = await service.get_state_events_by_job_id(
            group_context=make_group_context(),
            job_id="missing",
            event_types=["task_started"],
        )
        assert result is None

    @pytest.mark.asyncio
    async def test_state_events_returns_empty_list_when_no_events_yet(
        self, service, mock_history_repo, mock_trace_repo
    ):
        """Authorized but no lifecycle events → empty list (endpoint returns {})."""
        execution = make_execution_obj(id=10)
        mock_history_repo.get_run_summary_by_job_id = AsyncMock(return_value=execution)
        mock_trace_repo.get_state_events_by_job_id = AsyncMock(return_value=[])

        result = await service.get_state_events_by_job_id(
            group_context=None,
            job_id="job-abc-123",
            event_types=["task_started"],
        )
        assert result == []

    @pytest.mark.asyncio
    async def test_returns_none_access_denied(self, service, mock_history_repo):
        """Execution exists but user does not have group access."""
        # With group filter -> None (no access)
        # Without group filter -> found (exists for another group)
        mock_history_repo.get_run_summary_by_job_id = AsyncMock(
            side_effect=[None, make_execution_obj(group_id="other-group")]
        )

        result = await service.get_traces_by_job_id(
            group_context=make_group_context(), job_id="job-abc-123"
        )
        assert result is None

    @pytest.mark.asyncio
    async def test_no_group_context_passes_none(
        self, service, mock_history_repo, mock_trace_repo
    ):
        execution = make_execution_obj()
        mock_history_repo.get_run_summary_by_job_id = AsyncMock(return_value=execution)
        mock_trace_repo.get_by_job_id = AsyncMock(return_value=[])
        mock_trace_repo.get_by_run_id = AsyncMock(return_value=[])

        result = await service.get_traces_by_job_id(
            group_context=None, job_id="job-abc-123"
        )
        assert result is not None
        mock_history_repo.get_run_summary_by_job_id.assert_any_await(
            "job-abc-123", group_ids=None
        )

    @pytest.mark.asyncio
    async def test_sqlalchemy_error_propagates(self, service, mock_history_repo):
        mock_history_repo.get_run_summary_by_job_id = AsyncMock(
            side_effect=SQLAlchemyError("db error")
        )
        with pytest.raises(SQLAlchemyError):
            await service.get_traces_by_job_id(group_context=None, job_id="job-abc-123")

    @pytest.mark.asyncio
    async def test_generic_exception_propagates(self, service, mock_history_repo):
        mock_history_repo.get_run_summary_by_job_id = AsyncMock(
            side_effect=RuntimeError("oops")
        )
        with pytest.raises(RuntimeError):
            await service.get_traces_by_job_id(group_context=None, job_id="job-abc-123")

    @pytest.mark.asyncio
    async def test_fallback_traces_with_job_id_already_set(
        self, service, mock_history_repo, mock_trace_repo
    ):
        """Fallback traces that already have job_id set should not be overwritten."""
        execution = make_execution_obj(id=10)
        mock_history_repo.get_run_summary_by_job_id = AsyncMock(return_value=execution)

        mock_trace_repo.get_by_job_id = AsyncMock(return_value=[])
        fallback_trace = make_trace_obj(job_id="existing-job")
        mock_trace_repo.get_by_run_id = AsyncMock(return_value=[fallback_trace])

        result = await service.get_traces_by_job_id(
            group_context=None, job_id="job-abc-123"
        )
        assert result is not None
        # Should not overwrite the existing job_id
        assert fallback_trace.job_id == "existing-job"
