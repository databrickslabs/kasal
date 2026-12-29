"""ExecutionHistoryRepository: deleting one run, a job's runs, all runs and runs older than a cutoff."""

from datetime import datetime
from unittest.mock import AsyncMock, MagicMock

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from src.repositories.execution_history_repository import ExecutionHistoryRepository


class TestDeleteExecution:
    """Tests for delete_execution method."""

    @pytest.fixture
    def mock_session(self):
        """Create mock async session."""
        session = MagicMock(spec=AsyncSession)
        session.execute = AsyncMock()
        session.flush = AsyncMock()
        session.commit = AsyncMock()
        session.rollback = AsyncMock()
        return session

    @pytest.fixture
    def repository(self, mock_session):
        """Create repository with mock session."""
        return ExecutionHistoryRepository(mock_session)

    @pytest.mark.asyncio
    async def test_delete_execution_success(self, repository, mock_session):
        """Test successful execution deletion."""
        mock_execution = MagicMock(id=1, job_id="job-123", flow_uuid="flow-uuid-1")
        mock_find_result = MagicMock()
        mock_find_result.scalars.return_value.first.return_value = mock_execution

        mock_task_delete_result = MagicMock(rowcount=2)
        mock_error_delete_result = MagicMock(rowcount=1)
        mock_run_delete_result = MagicMock(rowcount=1)

        mock_session.execute = AsyncMock(
            side_effect=[
                mock_find_result,
                mock_task_delete_result,
                mock_error_delete_result,
                mock_run_delete_result,
                MagicMock(rowcount=1),  # delete orphaned FlowState
            ]
        )

        result = await repository.delete_execution(1)

        assert result is not None
        assert result["execution_id"] == 1
        assert result["job_id"] == "job-123"
        assert result["task_status_count"] == 2
        assert result["error_trace_count"] == 1
        assert result["flow_state_count"] == 1
        mock_session.flush.assert_called_once()

    @pytest.mark.asyncio
    async def test_delete_execution_not_found(self, repository, mock_session):
        """Test deletion when execution not found."""
        mock_find_result = MagicMock()
        mock_find_result.scalars.return_value.first.return_value = None
        mock_session.execute = AsyncMock(return_value=mock_find_result)

        result = await repository.delete_execution(999)

        assert result is None


class TestDeleteExecutionByJobId:
    """Tests for delete_execution_by_job_id method."""

    @pytest.fixture
    def mock_session(self):
        """Create mock async session."""
        session = MagicMock(spec=AsyncSession)
        session.execute = AsyncMock()
        session.flush = AsyncMock()
        return session

    @pytest.fixture
    def repository(self, mock_session):
        """Create repository with mock session."""
        return ExecutionHistoryRepository(mock_session)

    @pytest.mark.asyncio
    async def test_delete_by_job_id_success(self, repository, mock_session):
        """Test successful deletion by job_id."""
        mock_execution = MagicMock(id=1, job_id="job-123", flow_uuid=None)
        mock_find_result = MagicMock()
        mock_find_result.scalars.return_value.first.return_value = mock_execution

        mock_task_delete_result = MagicMock(rowcount=2)
        mock_error_delete_result = MagicMock(rowcount=0)
        mock_run_delete_result = MagicMock(rowcount=1)

        mock_session.execute = AsyncMock(
            side_effect=[
                mock_find_result,
                mock_task_delete_result,
                mock_error_delete_result,
                mock_run_delete_result,
            ]
        )

        result = await repository.delete_execution_by_job_id("job-123")

        assert result is not None
        assert result["job_id"] == "job-123"
        # A crew run has no flow_uuid, so no flow_states query is issued at all.
        assert result["flow_state_count"] == 0


class TestDeleteAllExecutions:
    """Tests for delete_all_executions method."""

    @pytest.fixture
    def mock_session(self):
        """Create mock async session."""
        session = MagicMock(spec=AsyncSession)
        session.execute = AsyncMock()
        session.flush = AsyncMock()
        return session

    @pytest.fixture
    def repository(self, mock_session):
        """Create repository with mock session."""
        return ExecutionHistoryRepository(mock_session)

    @pytest.mark.asyncio
    async def test_delete_all_with_group_filter(self, repository, mock_session):
        """Test deleting all executions for specific groups."""
        # Mock finding executions for the group
        mock_exec_result = MagicMock()
        mock_exec_result.fetchall.return_value = [
            (1, "job-1", "flow-uuid-1"),
            (2, "job-2", None),
        ]

        mock_task_delete_result = MagicMock(rowcount=5)
        mock_error_delete_result = MagicMock(rowcount=2)
        mock_run_delete_result = MagicMock(rowcount=2)

        # The group path issues 8 executes in order: select the rows, delete
        # TaskStatus, delete ErrorTrace, delete ExecutionTrace (by run_id then
        # job_id), delete LLMUsageBilling, delete ExecutionHistory, then delete
        # the flow_states no surviving run references. The FK children are
        # cleared before the run rows so the delete never violates a constraint;
        # their results are unused (run_count = len(execution_ids)). The
        # flow_states delete comes LAST because "orphaned" is only true once the
        # runs are gone.
        mock_session.execute = AsyncMock(
            side_effect=[
                mock_exec_result,
                mock_task_delete_result,
                mock_error_delete_result,
                MagicMock(),  # delete ExecutionTrace by run_id
                MagicMock(),  # delete ExecutionTrace by job_id
                MagicMock(),  # delete LLMUsageBilling
                mock_run_delete_result,  # delete ExecutionHistory
                MagicMock(rowcount=1),  # delete orphaned FlowState
            ]
        )

        result = await repository.delete_all_executions(group_ids=["group-1"])

        assert result["run_count"] == 2
        assert result["task_status_count"] == 5
        assert result["error_trace_count"] == 2
        assert result["flow_state_count"] == 1

    @pytest.mark.asyncio
    async def test_delete_all_without_group_filter(self, repository, mock_session):
        """Test deleting all executions (admin access)."""
        mock_task_delete_result = MagicMock(rowcount=10)
        mock_error_delete_result = MagicMock(rowcount=5)
        mock_count_result = MagicMock()
        mock_count_result.scalar.return_value = 5
        mock_run_delete_result = MagicMock(rowcount=5)

        # The admin (no-group) path issues 7 executes in order: delete
        # TaskStatus, delete ErrorTrace, delete ExecutionTrace, delete
        # LLMUsageBilling, count ExecutionHistory, delete ExecutionHistory, then
        # delete every FlowState row — with no executions left, all flow state
        # is orphaned, so this one is unfiltered.
        # FK children are cleared before the run rows; run_count comes from the
        # count select, not the delete rowcount.
        mock_session.execute = AsyncMock(
            side_effect=[
                mock_task_delete_result,
                mock_error_delete_result,
                MagicMock(),  # delete ExecutionTrace
                MagicMock(),  # delete LLMUsageBilling
                mock_count_result,
                mock_run_delete_result,  # delete ExecutionHistory
                MagicMock(rowcount=4),  # delete all FlowState
            ]
        )

        result = await repository.delete_all_executions()

        assert result["run_count"] == 5
        assert result["task_status_count"] == 10
        assert result["flow_state_count"] == 4

    @pytest.mark.asyncio
    async def test_delete_all_empty_result(self, repository, mock_session):
        """Test deleting when no executions exist for group."""
        mock_exec_result = MagicMock()
        mock_exec_result.fetchall.return_value = []

        mock_session.execute = AsyncMock(return_value=mock_exec_result)

        result = await repository.delete_all_executions(group_ids=["empty-group"])

        assert result["run_count"] == 0
        assert result["task_status_count"] == 0
        assert result["error_trace_count"] == 0
        assert result["flow_state_count"] == 0


class TestDeleteOlderThan:
    """Tests for delete_older_than method."""

    @pytest.fixture
    def mock_session(self):
        """Create mock async session."""
        session = MagicMock(spec=AsyncSession)
        session.execute = AsyncMock()
        session.flush = AsyncMock()
        return session

    @pytest.fixture
    def repository(self, mock_session):
        """Create repository with mock session."""
        return ExecutionHistoryRepository(mock_session)

    @pytest.mark.asyncio
    async def test_delete_older_than_with_matching_records(
        self, repository, mock_session
    ):
        """Test deleting records older than cutoff date."""
        cutoff = datetime(2025, 1, 1)

        # Mock: select returns executions to delete
        mock_fetch_result = MagicMock()
        mock_fetch_result.fetchall.return_value = [
            (1, "job-1", "flow-uuid-1"),
            (2, "job-2", None),
        ]

        # Mock: delete task_status returns rowcount
        mock_task_status_result = MagicMock()
        mock_task_status_result.rowcount = 3

        # Mock: delete error_trace returns rowcount
        mock_error_trace_result = MagicMock()
        mock_error_trace_result.rowcount = 1

        # Mock: delete executionhistory returns rowcount
        mock_run_result = MagicMock()
        mock_run_result.rowcount = 2

        # Mock: delete orphaned flow_states returns rowcount
        mock_flow_state_result = MagicMock()
        mock_flow_state_result.rowcount = 1

        mock_session.execute = AsyncMock(
            side_effect=[
                mock_fetch_result,  # select execution ids
                mock_task_status_result,  # delete taskstatus
                mock_error_trace_result,  # delete errortrace
                mock_run_result,  # delete executionhistory
                mock_flow_state_result,  # delete orphaned flow_states
            ]
        )

        result = await repository.delete_older_than(cutoff)

        assert result == {
            "executionhistory": 2,
            "taskstatus": 3,
            "errortrace": 1,
            "flow_states": 1,
        }
        mock_session.flush.assert_called_once()
        # +1 for the orphaned flow_states delete
        assert mock_session.execute.call_count == 5

    @pytest.mark.asyncio
    async def test_delete_older_than_no_matching_records(
        self, repository, mock_session
    ):
        """Test when no records match the cutoff date."""
        cutoff = datetime(2020, 1, 1)

        mock_fetch_result = MagicMock()
        mock_fetch_result.fetchall.return_value = []

        mock_session.execute = AsyncMock(return_value=mock_fetch_result)

        result = await repository.delete_older_than(cutoff)

        assert result == {
            "executionhistory": 0,
            "taskstatus": 0,
            "errortrace": 0,
            "flow_states": 0,
        }
        # Only the initial select should be called
        mock_session.execute.assert_called_once()
        mock_session.flush.assert_not_called()

    @pytest.mark.asyncio
    async def test_delete_older_than_no_session_raises(self):
        """Test that missing session raises RuntimeError."""
        repo = ExecutionHistoryRepository(None)

        with pytest.raises(RuntimeError, match="requires a session"):
            await repo.delete_older_than(datetime(2025, 1, 1))

    @pytest.mark.asyncio
    async def test_delete_older_than_database_error_propagates(
        self, repository, mock_session
    ):
        """Test that database errors are propagated."""
        mock_session.execute = AsyncMock(side_effect=Exception("DB connection lost"))

        with pytest.raises(Exception, match="DB connection lost"):
            await repository.delete_older_than(datetime(2025, 1, 1))
