"""ExecutionService.list_executions: rows from the database and the in-memory registry."""

from datetime import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.execution.service import ExecutionService

from .support import LISTING_HISTORY, make_service, mock_execution_repo


class TestListExecutions:
    @pytest.mark.asyncio
    async def test_returns_empty_when_no_session(self):
        svc = make_service()
        svc.session = None
        ExecutionService.executions.clear()
        # No session -> logs error and db_executions=[], then returns memory executions
        # Memory is also empty -> returns []
        result = await svc.list_executions()
        assert result == []

    @pytest.mark.asyncio
    async def test_lists_from_db_and_memory(self):
        session = AsyncMock()
        svc = make_service(session=session)

        fake_exec = SimpleNamespace(
            job_id="job-1",
            status="COMPLETED",
            created_at=datetime(2024, 1, 1),
            completed_at=datetime(2024, 1, 2),
            run_name="run-1",
            error=None,
            group_email="u@e.com",
            group_id="g1",
            execution_type=None,
            input_execution_type="flow",
            harness="kasal",
            flow_id=None,
            input_flow_id="f-1",
            crew_id=None,
            model="m",
            result_preview='{"content": "done"}',
        )

        ExecutionService.executions.clear()

        mock_repo = AsyncMock()
        mock_repo.get_execution_summaries = AsyncMock(return_value=[fake_exec])
        with mock_execution_repo(mock_repo):
            results = await svc.list_executions(group_ids=["g1"])

        assert len(results) == 1
        assert results[0]["execution_id"] == "job-1"
        assert results[0]["execution_type"] == "flow"
        assert results[0]["flow_id"] == "f-1"
        assert results[0]["result_preview"] == '{"content": "done"}'
        assert "result" not in results[0] and "inputs" not in results[0]
        ExecutionService.executions.clear()

    @pytest.mark.asyncio
    async def test_includes_memory_only_executions(self):
        svc = make_service(session=AsyncMock())
        # Scoped to its group (see test_run_registry_tenancy.py).
        ExecutionService.executions["mem-only"] = {"status": "RUNNING", "group_id": "g"}
        mock_repo = AsyncMock()
        mock_repo.get_execution_summaries = AsyncMock(return_value=[])
        history = MagicMock()
        history.return_value.get_execution_statuses_by_job_ids = AsyncMock()
        with mock_execution_repo(mock_repo), patch(LISTING_HISTORY, history):
            results = await svc.list_executions(group_ids=["g"])
        assert [r["execution_id"] for r in results] == ["mem-only"]
        ExecutionService.executions.clear()

    @pytest.mark.asyncio
    async def test_reraises_exception(self):
        session = AsyncMock()
        svc = make_service(session=session)
        mock_repo_cls = MagicMock(side_effect=Exception("db crash"))
        with (
            patch(
                "src.repositories.execution_repository.ExecutionRepository",
                mock_repo_cls,
            ),
            pytest.raises(Exception, match="db crash"),
        ):
            await svc.list_executions()


class TestTheRunListSaysWhichHarnessRanEach:
    """The run list is where "what ran this?" is actually asked.

    `execution_history.harness` reached the single-run status response but not
    the LIST, so the Job History column that renders it had nothing to render —
    the field was absent from every row.
    """

    @staticmethod
    def _row(**overrides):
        row = SimpleNamespace(
            job_id="job-1",
            status="COMPLETED",
            created_at=datetime(2024, 1, 1),
            completed_at=datetime(2024, 1, 2),
            run_name="run-1",
            result=None,
            error=None,
            group_email="a@b.c",
            group_id="g1",
            inputs={},
            execution_type="crew",
            flow_id=None,
            harness="crewai",
            agents_yaml=None,
            tasks_yaml=None,
            # summary-projection columns
            crew_id=None,
            input_execution_type=None,
            input_flow_id=None,
            model=None,
            result_preview=None,
        )
        for key, value in overrides.items():
            setattr(row, key, value)
        return row

    @pytest.mark.asyncio
    async def test_each_row_carries_its_harness(self):
        svc = make_service(session=AsyncMock())
        mock_repo = AsyncMock()
        mock_repo.get_execution_summaries = AsyncMock(return_value=[self._row()])
        with patch(
            "src.repositories.execution_repository.ExecutionRepository",
            MagicMock(return_value=mock_repo),
        ):
            rows = await svc.list_executions(group_ids=["g1"])

        assert rows and rows[0]["harness"] == "crewai"

    @pytest.mark.asyncio
    async def test_a_row_without_the_column_still_lists(self):
        row = self._row()
        del row.harness
        svc = make_service(session=AsyncMock())
        mock_repo = AsyncMock()
        mock_repo.get_execution_history = AsyncMock(return_value=([row], 1))
        with patch(
            "src.repositories.execution_repository.ExecutionRepository",
            MagicMock(return_value=mock_repo),
        ):
            # Whole ORM rows (include_payload) are read with getattr.
            rows = await svc.list_executions(group_ids=["g1"], include_payload=True)

        assert rows and rows[0]["harness"] is None
