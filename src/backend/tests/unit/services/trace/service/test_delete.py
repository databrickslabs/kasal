"""Deleting traces by id, run, job and group."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from sqlalchemy.exc import SQLAlchemyError

from .support import make_execution_obj, make_group_context, make_trace_obj


# =========================================================================
# delete_trace
# =========================================================================
class TestDeleteTrace:

    @pytest.mark.asyncio
    async def test_deletes_existing_trace(self, service, mock_trace_repo):
        trace = make_trace_obj(id=5)
        mock_trace_repo.get_by_id = AsyncMock(return_value=trace)
        mock_trace_repo.delete_by_id = AsyncMock(return_value=1)

        result = await service.delete_trace(5)
        assert result is not None
        assert result.deleted_traces == 1
        assert "5" in result.message

    @pytest.mark.asyncio
    async def test_returns_none_when_not_found(self, service, mock_trace_repo):
        mock_trace_repo.get_by_id = AsyncMock(return_value=None)

        result = await service.delete_trace(999)
        assert result is None

    @pytest.mark.asyncio
    async def test_sqlalchemy_error_propagates(self, service, mock_trace_repo):
        mock_trace_repo.get_by_id = AsyncMock(side_effect=SQLAlchemyError("db"))
        with pytest.raises(SQLAlchemyError):
            await service.delete_trace(1)

    @pytest.mark.asyncio
    async def test_generic_exception_propagates(self, service, mock_trace_repo):
        mock_trace_repo.get_by_id = AsyncMock(side_effect=RuntimeError("err"))
        with pytest.raises(RuntimeError):
            await service.delete_trace(1)


# =========================================================================
# delete_trace_with_group_check
# =========================================================================
class TestDeleteTraceWithGroupCheck:

    @pytest.mark.asyncio
    async def test_deletes_when_authorized(
        self, service, mock_trace_repo, mock_history_repo
    ):
        trace = make_trace_obj(id=5, job_id="j1")
        mock_trace_repo.get_by_id = AsyncMock(return_value=trace)
        mock_history_repo.get_run_by_job_id = AsyncMock(
            return_value=make_execution_obj()
        )
        mock_trace_repo.delete_by_id = AsyncMock(return_value=1)

        ctx = make_group_context()
        result = await service.delete_trace_with_group_check(5, ctx)
        assert result is not None
        assert result.deleted_traces == 1

    @pytest.mark.asyncio
    async def test_returns_none_when_not_found(self, service, mock_trace_repo):
        mock_trace_repo.get_by_id = AsyncMock(return_value=None)

        result = await service.delete_trace_with_group_check(999, make_group_context())
        assert result is None

    @pytest.mark.asyncio
    async def test_returns_none_when_not_authorized(
        self, service, mock_trace_repo, mock_history_repo
    ):
        trace = make_trace_obj(id=5, job_id="j1")
        mock_trace_repo.get_by_id = AsyncMock(return_value=trace)
        mock_history_repo.get_run_by_job_id = AsyncMock(return_value=None)

        ctx = make_group_context()
        result = await service.delete_trace_with_group_check(5, ctx)
        assert result is None

    @pytest.mark.asyncio
    async def test_deletes_when_no_job_id_on_trace(self, service, mock_trace_repo):
        """Trace without job_id skips group check, proceeds to delete."""
        trace = make_trace_obj(id=5, job_id=None)
        mock_trace_repo.get_by_id = AsyncMock(return_value=trace)
        mock_trace_repo.delete_by_id = AsyncMock(return_value=1)

        ctx = make_group_context()
        result = await service.delete_trace_with_group_check(5, ctx)
        assert result is not None

    @pytest.mark.asyncio
    async def test_deletes_when_no_group_context(self, service, mock_trace_repo):
        """No group_context skips auth check."""
        trace = make_trace_obj(id=5, job_id="j1")
        mock_trace_repo.get_by_id = AsyncMock(return_value=trace)
        mock_trace_repo.delete_by_id = AsyncMock(return_value=1)

        result = await service.delete_trace_with_group_check(
            5, SimpleNamespace(group_ids=None)
        )
        assert result is not None

    @pytest.mark.asyncio
    async def test_deletes_when_group_ids_empty(self, service, mock_trace_repo):
        trace = make_trace_obj(id=5, job_id="j1")
        mock_trace_repo.get_by_id = AsyncMock(return_value=trace)
        mock_trace_repo.delete_by_id = AsyncMock(return_value=1)

        result = await service.delete_trace_with_group_check(
            5, SimpleNamespace(group_ids=[])
        )
        assert result is not None

    @pytest.mark.asyncio
    async def test_sqlalchemy_error_propagates(self, service, mock_trace_repo):
        mock_trace_repo.get_by_id = AsyncMock(side_effect=SQLAlchemyError("db"))
        with pytest.raises(SQLAlchemyError):
            await service.delete_trace_with_group_check(1, make_group_context())

    @pytest.mark.asyncio
    async def test_generic_exception_propagates(self, service, mock_trace_repo):
        mock_trace_repo.get_by_id = AsyncMock(side_effect=RuntimeError("fail"))
        with pytest.raises(RuntimeError):
            await service.delete_trace_with_group_check(1, make_group_context())


# =========================================================================
# delete_traces_by_run_id
# =========================================================================
class TestDeleteTracesByRunId:

    @pytest.mark.asyncio
    async def test_deletes_and_returns_count(self, service, mock_trace_repo):
        mock_trace_repo.delete_by_run_id = AsyncMock(return_value=3)

        result = await service.delete_traces_by_run_id(10)
        assert result.deleted_traces == 3
        assert "10" in result.message

    @pytest.mark.asyncio
    async def test_zero_deleted(self, service, mock_trace_repo):
        mock_trace_repo.delete_by_run_id = AsyncMock(return_value=0)

        result = await service.delete_traces_by_run_id(10)
        assert result.deleted_traces == 0

    @pytest.mark.asyncio
    async def test_sqlalchemy_error_propagates(self, service, mock_trace_repo):
        mock_trace_repo.delete_by_run_id = AsyncMock(side_effect=SQLAlchemyError("db"))
        with pytest.raises(SQLAlchemyError):
            await service.delete_traces_by_run_id(10)

    @pytest.mark.asyncio
    async def test_generic_exception_propagates(self, service, mock_trace_repo):
        mock_trace_repo.delete_by_run_id = AsyncMock(side_effect=RuntimeError("err"))
        with pytest.raises(RuntimeError):
            await service.delete_traces_by_run_id(10)


# =========================================================================
# delete_traces_by_run_id_with_group_check
# =========================================================================
class TestDeleteTracesByRunIdWithGroupCheck:

    @pytest.mark.asyncio
    async def test_deletes_when_authorized(
        self, service, mock_history_repo, mock_trace_repo
    ):
        mock_history_repo.get_run_by_id = AsyncMock(return_value=make_execution_obj())
        mock_trace_repo.delete_by_run_id = AsyncMock(return_value=2)

        ctx = make_group_context()
        result = await service.delete_traces_by_run_id_with_group_check(10, ctx)
        assert result.deleted_traces == 2

    @pytest.mark.asyncio
    async def test_returns_zero_when_not_authorized(self, service, mock_history_repo):
        mock_history_repo.get_run_by_id = AsyncMock(return_value=None)

        ctx = make_group_context()
        result = await service.delete_traces_by_run_id_with_group_check(10, ctx)
        assert result.deleted_traces == 0
        assert (
            "not authorized" in result.message.lower()
            or "not found" in result.message.lower()
        )

    @pytest.mark.asyncio
    async def test_deletes_when_no_group_context(self, service, mock_trace_repo):
        """No group context skips authorization, proceeds to delete."""
        mock_trace_repo.delete_by_run_id = AsyncMock(return_value=1)

        result = await service.delete_traces_by_run_id_with_group_check(10, None)
        assert result.deleted_traces == 1

    @pytest.mark.asyncio
    async def test_deletes_when_group_ids_empty(self, service, mock_trace_repo):
        mock_trace_repo.delete_by_run_id = AsyncMock(return_value=1)

        ctx = make_group_context(group_ids=[])
        result = await service.delete_traces_by_run_id_with_group_check(10, ctx)
        assert result.deleted_traces == 1

    @pytest.mark.asyncio
    async def test_sqlalchemy_error_propagates(self, service, mock_history_repo):
        mock_history_repo.get_run_by_id = AsyncMock(side_effect=SQLAlchemyError("db"))
        with pytest.raises(SQLAlchemyError):
            await service.delete_traces_by_run_id_with_group_check(
                10, make_group_context()
            )

    @pytest.mark.asyncio
    async def test_generic_exception_propagates(self, service, mock_history_repo):
        mock_history_repo.get_run_by_id = AsyncMock(side_effect=RuntimeError("err"))
        with pytest.raises(RuntimeError):
            await service.delete_traces_by_run_id_with_group_check(
                10, make_group_context()
            )


# =========================================================================
# delete_traces_by_job_id
# =========================================================================
class TestDeleteTracesByJobId:

    @pytest.mark.asyncio
    async def test_deletes_and_returns_count(self, service, mock_trace_repo):
        mock_trace_repo.delete_by_job_id = AsyncMock(return_value=5)

        result = await service.delete_traces_by_job_id("j1")
        assert result.deleted_traces == 5
        assert "j1" in result.message

    @pytest.mark.asyncio
    async def test_zero_deleted(self, service, mock_trace_repo):
        mock_trace_repo.delete_by_job_id = AsyncMock(return_value=0)

        result = await service.delete_traces_by_job_id("j1")
        assert result.deleted_traces == 0

    @pytest.mark.asyncio
    async def test_sqlalchemy_error_propagates(self, service, mock_trace_repo):
        mock_trace_repo.delete_by_job_id = AsyncMock(side_effect=SQLAlchemyError("db"))
        with pytest.raises(SQLAlchemyError):
            await service.delete_traces_by_job_id("j1")

    @pytest.mark.asyncio
    async def test_generic_exception_propagates(self, service, mock_trace_repo):
        mock_trace_repo.delete_by_job_id = AsyncMock(side_effect=RuntimeError("fail"))
        with pytest.raises(RuntimeError):
            await service.delete_traces_by_job_id("j1")


# =========================================================================
# delete_traces_by_job_id_with_group_check
# =========================================================================
class TestDeleteTracesByJobIdWithGroupCheck:

    @pytest.mark.asyncio
    async def test_deletes_when_authorized(
        self, service, mock_history_repo, mock_trace_repo
    ):
        mock_history_repo.get_run_by_job_id = AsyncMock(
            return_value=make_execution_obj()
        )
        mock_trace_repo.delete_by_job_id = AsyncMock(return_value=3)

        ctx = make_group_context()
        result = await service.delete_traces_by_job_id_with_group_check("j1", ctx)
        assert result.deleted_traces == 3

    @pytest.mark.asyncio
    async def test_returns_zero_when_not_authorized(self, service, mock_history_repo):
        mock_history_repo.get_run_by_job_id = AsyncMock(return_value=None)

        ctx = make_group_context()
        result = await service.delete_traces_by_job_id_with_group_check("j1", ctx)
        assert result.deleted_traces == 0
        assert (
            "not found" in result.message.lower()
            or "not authorized" in result.message.lower()
        )

    @pytest.mark.asyncio
    async def test_deletes_when_no_group_context(self, service, mock_trace_repo):
        mock_trace_repo.delete_by_job_id = AsyncMock(return_value=2)

        result = await service.delete_traces_by_job_id_with_group_check("j1", None)
        assert result.deleted_traces == 2

    @pytest.mark.asyncio
    async def test_deletes_when_group_ids_empty(self, service, mock_trace_repo):
        mock_trace_repo.delete_by_job_id = AsyncMock(return_value=2)

        ctx = make_group_context(group_ids=[])
        result = await service.delete_traces_by_job_id_with_group_check("j1", ctx)
        assert result.deleted_traces == 2

    @pytest.mark.asyncio
    async def test_sqlalchemy_error_propagates(self, service, mock_history_repo):
        mock_history_repo.get_run_by_job_id = AsyncMock(
            side_effect=SQLAlchemyError("db")
        )
        with pytest.raises(SQLAlchemyError):
            await service.delete_traces_by_job_id_with_group_check(
                "j1", make_group_context()
            )

    @pytest.mark.asyncio
    async def test_generic_exception_propagates(self, service, mock_history_repo):
        mock_history_repo.get_run_by_job_id = AsyncMock(side_effect=RuntimeError("err"))
        with pytest.raises(RuntimeError):
            await service.delete_traces_by_job_id_with_group_check(
                "j1", make_group_context()
            )


# =========================================================================
# delete_all_traces
# =========================================================================
class TestDeleteAllTraces:

    @pytest.mark.asyncio
    async def test_deletes_all(self, service, mock_trace_repo):
        mock_trace_repo.delete_all = AsyncMock(return_value=100)

        result = await service.delete_all_traces()
        assert result.deleted_traces == 100
        assert "100" in result.message

    @pytest.mark.asyncio
    async def test_zero_deleted(self, service, mock_trace_repo):
        mock_trace_repo.delete_all = AsyncMock(return_value=0)

        result = await service.delete_all_traces()
        assert result.deleted_traces == 0

    @pytest.mark.asyncio
    async def test_sqlalchemy_error_propagates(self, service, mock_trace_repo):
        mock_trace_repo.delete_all = AsyncMock(side_effect=SQLAlchemyError("db"))
        with pytest.raises(SQLAlchemyError):
            await service.delete_all_traces()

    @pytest.mark.asyncio
    async def test_generic_exception_propagates(self, service, mock_trace_repo):
        mock_trace_repo.delete_all = AsyncMock(side_effect=RuntimeError("fail"))
        with pytest.raises(RuntimeError):
            await service.delete_all_traces()


# =========================================================================
# delete_all_traces_for_group
# =========================================================================
class TestDeleteAllTracesForGroup:

    @pytest.mark.asyncio
    async def test_deletes_for_group(self, service, mock_history_repo, mock_trace_repo):
        # get_job_ids_for_groups returns JOB IDS. These tests used to stub
        # `get_all_executions_for_groups`, a method that did not exist on the
        # repository — so they passed while production raised AttributeError and
        # deleted nothing.
        mock_history_repo.get_job_ids_for_groups = AsyncMock(return_value=["j1", "j2"])
        mock_trace_repo.delete_by_job_id = AsyncMock(side_effect=[3, 2])

        ctx = make_group_context()
        result = await service.delete_all_traces_for_group(ctx)
        assert result.deleted_traces == 5

    @pytest.mark.asyncio
    async def test_returns_zero_when_no_group_context(self, service):
        result = await service.delete_all_traces_for_group(None)
        assert result.deleted_traces == 0
        assert "no group context" in result.message.lower()

    @pytest.mark.asyncio
    async def test_returns_zero_when_group_ids_empty(self, service):
        ctx = make_group_context(group_ids=[])
        result = await service.delete_all_traces_for_group(ctx)
        assert result.deleted_traces == 0

    @pytest.mark.asyncio
    async def test_returns_zero_when_group_ids_none(self, service):
        ctx = make_group_context(group_ids=None)
        result = await service.delete_all_traces_for_group(ctx)
        assert result.deleted_traces == 0

    @pytest.mark.asyncio
    async def test_returns_zero_when_no_executions(self, service, mock_history_repo):
        mock_history_repo.get_job_ids_for_groups = AsyncMock(return_value=[])
        ctx = make_group_context()
        result = await service.delete_all_traces_for_group(ctx)
        assert result.deleted_traces == 0
        assert "no executions" in result.message.lower()

    @pytest.mark.asyncio
    async def test_skips_executions_without_job_id(
        self, service, mock_history_repo, mock_trace_repo
    ):
        # A None job_id must be skipped, not passed to delete_by_job_id.
        mock_history_repo.get_job_ids_for_groups = AsyncMock(return_value=[None, "j2"])
        mock_trace_repo.delete_by_job_id = AsyncMock(return_value=4)

        ctx = make_group_context()
        result = await service.delete_all_traces_for_group(ctx)
        assert result.deleted_traces == 4
        # Only called once for exec_with_job
        mock_trace_repo.delete_by_job_id.assert_awaited_once_with("j2")

    @pytest.mark.asyncio
    async def test_sqlalchemy_error_propagates(self, service, mock_history_repo):
        mock_history_repo.get_job_ids_for_groups = AsyncMock(
            side_effect=SQLAlchemyError("db")
        )
        with pytest.raises(SQLAlchemyError):
            await service.delete_all_traces_for_group(make_group_context())

    @pytest.mark.asyncio
    async def test_generic_exception_propagates(self, service, mock_history_repo):
        mock_history_repo.get_job_ids_for_groups = AsyncMock(
            side_effect=RuntimeError("fail")
        )
        with pytest.raises(RuntimeError):
            await service.delete_all_traces_for_group(make_group_context())
