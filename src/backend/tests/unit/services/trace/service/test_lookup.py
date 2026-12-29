"""Listing traces and fetching one, with and without the group check."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from sqlalchemy.exc import SQLAlchemyError

from .support import make_execution_obj, make_group_context, make_trace_obj


# =========================================================================
# get_all_traces
# =========================================================================
class TestGetAllTraces:

    @pytest.mark.asyncio
    async def test_returns_paginated_list(self, service, mock_trace_repo):
        trace = make_trace_obj()
        mock_trace_repo.get_all_traces = AsyncMock(return_value=([trace], 1))

        result = await service.get_all_traces(limit=50, offset=0)
        assert result.total == 1
        assert result.limit == 50
        assert result.offset == 0
        assert len(result.traces) == 1

    @pytest.mark.asyncio
    async def test_returns_empty_list(self, service, mock_trace_repo):
        mock_trace_repo.get_all_traces = AsyncMock(return_value=([], 0))

        result = await service.get_all_traces()
        assert result.total == 0
        assert len(result.traces) == 0

    @pytest.mark.asyncio
    async def test_sqlalchemy_error_propagates(self, service, mock_trace_repo):
        mock_trace_repo.get_all_traces = AsyncMock(
            side_effect=SQLAlchemyError("db fail")
        )
        with pytest.raises(SQLAlchemyError):
            await service.get_all_traces()

    @pytest.mark.asyncio
    async def test_generic_exception_propagates(self, service, mock_trace_repo):
        mock_trace_repo.get_all_traces = AsyncMock(side_effect=ValueError("bad"))
        with pytest.raises(ValueError):
            await service.get_all_traces()


# =========================================================================
# get_all_traces_for_group
# =========================================================================
class TestGetAllTracesForGroup:
    """Perf (W7.4): ONE group-scoped page query + ONE COUNT. The old
    implementation walked every execution in the group with a query per job
    (N+1) and reported a total capped at 100 per job."""

    @pytest.mark.asyncio
    async def test_returns_traces_for_group_in_a_single_repo_call(
        self, service, mock_trace_repo
    ):
        t1 = make_trace_obj(id=2, job_id="j2")
        t2 = make_trace_obj(id=1, job_id="j1")
        mock_trace_repo.get_by_group_ids = AsyncMock(return_value=([t1, t2], 2))

        ctx = make_group_context()
        result = await service.get_all_traces_for_group(ctx, limit=10, offset=0)

        assert result.total == 2
        assert len(result.traces) == 2
        mock_trace_repo.get_by_group_ids.assert_awaited_once_with(
            ctx.group_ids, limit=10, offset=0
        )

    @pytest.mark.asyncio
    async def test_returns_empty_when_no_group_context(self, service):
        result = await service.get_all_traces_for_group(group_context=None)
        assert result.total == 0

    @pytest.mark.asyncio
    async def test_returns_empty_when_group_ids_empty(self, service):
        # Built directly: the helper coerces [] back to a default group.
        ctx = SimpleNamespace(group_ids=[], group_email="test@example.com")
        result = await service.get_all_traces_for_group(group_context=ctx)
        assert result.total == 0

    @pytest.mark.asyncio
    async def test_returns_empty_when_group_has_no_traces(
        self, service, mock_trace_repo
    ):
        mock_trace_repo.get_by_group_ids = AsyncMock(return_value=([], 0))
        result = await service.get_all_traces_for_group(make_group_context())
        assert result.total == 0

    @pytest.mark.asyncio
    async def test_pagination_pushed_into_sql_with_exact_total(
        self, service, mock_trace_repo
    ):
        page = [make_trace_obj(id=3), make_trace_obj(id=2)]
        mock_trace_repo.get_by_group_ids = AsyncMock(return_value=(page, 5))

        ctx = make_group_context()
        result = await service.get_all_traces_for_group(ctx, limit=2, offset=1)

        assert result.total == 5  # exact COUNT, not len(fetched)
        assert len(result.traces) == 2
        assert result.offset == 1
        mock_trace_repo.get_by_group_ids.assert_awaited_once_with(
            ctx.group_ids, limit=2, offset=1
        )

    @pytest.mark.asyncio
    async def test_sqlalchemy_error_propagates(self, service, mock_trace_repo):
        mock_trace_repo.get_by_group_ids = AsyncMock(side_effect=SQLAlchemyError("db"))
        with pytest.raises(SQLAlchemyError):
            await service.get_all_traces_for_group(make_group_context())

    @pytest.mark.asyncio
    async def test_generic_exception_propagates(self, service, mock_trace_repo):
        mock_trace_repo.get_by_group_ids = AsyncMock(side_effect=RuntimeError("fail"))
        with pytest.raises(RuntimeError):
            await service.get_all_traces_for_group(make_group_context())


# =========================================================================
# get_trace_by_id
# =========================================================================
class TestGetTraceById:

    @pytest.mark.asyncio
    async def test_returns_trace_item(self, service, mock_trace_repo):
        trace = make_trace_obj(id=42)
        mock_trace_repo.get_by_id = AsyncMock(return_value=trace)

        result = await service.get_trace_by_id(42)
        assert result is not None
        assert result.id == 42

    @pytest.mark.asyncio
    async def test_returns_none_when_not_found(self, service, mock_trace_repo):
        mock_trace_repo.get_by_id = AsyncMock(return_value=None)
        result = await service.get_trace_by_id(999)
        assert result is None

    @pytest.mark.asyncio
    async def test_sqlalchemy_error_propagates(self, service, mock_trace_repo):
        mock_trace_repo.get_by_id = AsyncMock(side_effect=SQLAlchemyError("db"))
        with pytest.raises(SQLAlchemyError):
            await service.get_trace_by_id(1)

    @pytest.mark.asyncio
    async def test_generic_exception_propagates(self, service, mock_trace_repo):
        mock_trace_repo.get_by_id = AsyncMock(side_effect=RuntimeError("oops"))
        with pytest.raises(RuntimeError):
            await service.get_trace_by_id(1)


# =========================================================================
# get_trace_by_id_with_group_check
# =========================================================================
class TestGetTraceByIdWithGroupCheck:

    @pytest.mark.asyncio
    async def test_returns_trace_when_authorized(
        self, service, mock_trace_repo, mock_history_repo
    ):
        trace = make_trace_obj(id=1, job_id="j1")
        mock_trace_repo.get_by_id = AsyncMock(return_value=trace)
        mock_history_repo.get_run_by_job_id = AsyncMock(
            return_value=make_execution_obj()
        )

        ctx = make_group_context()
        result = await service.get_trace_by_id_with_group_check(1, ctx)
        assert result is not None
        assert result.id == 1

    @pytest.mark.asyncio
    async def test_returns_none_when_trace_not_found(self, service, mock_trace_repo):
        mock_trace_repo.get_by_id = AsyncMock(return_value=None)

        ctx = make_group_context()
        result = await service.get_trace_by_id_with_group_check(1, ctx)
        assert result is None

    @pytest.mark.asyncio
    async def test_returns_none_when_not_authorized(
        self, service, mock_trace_repo, mock_history_repo
    ):
        trace = make_trace_obj(id=1, job_id="j1")
        mock_trace_repo.get_by_id = AsyncMock(return_value=trace)
        mock_history_repo.get_run_by_job_id = AsyncMock(return_value=None)

        ctx = make_group_context()
        result = await service.get_trace_by_id_with_group_check(1, ctx)
        assert result is None

    @pytest.mark.asyncio
    async def test_returns_trace_when_no_job_id(self, service, mock_trace_repo):
        """Trace without job_id skips group check and returns the trace."""
        trace = make_trace_obj(id=1, job_id=None)
        mock_trace_repo.get_by_id = AsyncMock(return_value=trace)

        ctx = make_group_context()
        result = await service.get_trace_by_id_with_group_check(1, ctx)
        assert result is not None

    @pytest.mark.asyncio
    async def test_returns_trace_when_no_group_context(self, service, mock_trace_repo):
        """Trace with job_id but no group context skips group check."""
        trace = make_trace_obj(id=1, job_id="j1")
        mock_trace_repo.get_by_id = AsyncMock(return_value=trace)

        result = await service.get_trace_by_id_with_group_check(
            1, SimpleNamespace(group_ids=None)
        )
        assert result is not None

    @pytest.mark.asyncio
    async def test_returns_trace_when_group_ids_empty(self, service, mock_trace_repo):
        """Empty group_ids list skips group check."""
        trace = make_trace_obj(id=1, job_id="j1")
        mock_trace_repo.get_by_id = AsyncMock(return_value=trace)

        result = await service.get_trace_by_id_with_group_check(
            1, SimpleNamespace(group_ids=[])
        )
        assert result is not None

    @pytest.mark.asyncio
    async def test_sqlalchemy_error_propagates(self, service, mock_trace_repo):
        mock_trace_repo.get_by_id = AsyncMock(side_effect=SQLAlchemyError("db"))
        with pytest.raises(SQLAlchemyError):
            await service.get_trace_by_id_with_group_check(1, make_group_context())

    @pytest.mark.asyncio
    async def test_generic_exception_propagates(self, service, mock_trace_repo):
        mock_trace_repo.get_by_id = AsyncMock(side_effect=RuntimeError("fail"))
        with pytest.raises(RuntimeError):
            await service.get_trace_by_id_with_group_check(1, make_group_context())
