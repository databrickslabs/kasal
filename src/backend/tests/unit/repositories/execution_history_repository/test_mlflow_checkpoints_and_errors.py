"""ExecutionHistoryRepository: the MLflow run id, flow checkpoints and database errors."""

from unittest.mock import AsyncMock, MagicMock

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from src.repositories.execution_history_repository import ExecutionHistoryRepository


class TestUpdateMlflowEvaluationRunId:
    """Tests for update_mlflow_evaluation_run_id method."""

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
    async def test_update_mlflow_run_id_success(self, repository, mock_session):
        """Test successful MLflow run ID update."""
        mock_execution = MagicMock()
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = mock_execution
        mock_session.execute = AsyncMock(return_value=mock_result)

        result = await repository.update_mlflow_evaluation_run_id(
            "job-123", "mlflow-run-456"
        )

        assert result is True
        assert mock_execution.mlflow_evaluation_run_id == "mlflow-run-456"
        mock_session.flush.assert_called_once()

    @pytest.mark.asyncio
    async def test_update_mlflow_run_id_not_found(self, repository, mock_session):
        """Test update when execution not found."""
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = None
        mock_session.execute = AsyncMock(return_value=mock_result)

        result = await repository.update_mlflow_evaluation_run_id(
            "non-existent", "mlflow-run"
        )

        assert result is False

    @pytest.mark.asyncio
    async def test_update_mlflow_run_id_error(self, repository, mock_session):
        """Test error handling during update."""
        mock_session.execute = AsyncMock(side_effect=Exception("Database error"))

        result = await repository.update_mlflow_evaluation_run_id(
            "job-123", "mlflow-run"
        )

        assert result is False


class TestGetCheckpointsForFlow:
    """Tests for get_checkpoints_for_flow method."""

    @pytest.fixture
    def mock_session(self):
        """Create mock async session."""
        session = MagicMock(spec=AsyncSession)
        session.execute = AsyncMock()
        return session

    @pytest.fixture
    def repository(self, mock_session):
        """Create repository with mock session."""
        return ExecutionHistoryRepository(mock_session)

    @pytest.mark.asyncio
    async def test_get_checkpoints_success(self, repository, mock_session):
        """Test getting checkpoints for a flow."""
        mock_checkpoints = [
            MagicMock(id=1, flow_uuid="uuid-1", checkpoint_status="active"),
            MagicMock(id=2, flow_uuid="uuid-2", checkpoint_status="active"),
        ]
        mock_result = MagicMock()
        mock_result.scalars.return_value.all.return_value = mock_checkpoints
        mock_session.execute = AsyncMock(return_value=mock_result)

        result = await repository.get_checkpoints_for_flow("flow-123")

        assert len(result) == 2
        assert result[0].flow_uuid == "uuid-1"

    @pytest.mark.asyncio
    async def test_get_checkpoints_with_group_filter(self, repository, mock_session):
        """Test getting checkpoints with group filtering."""
        mock_checkpoints = [MagicMock(id=1, flow_uuid="uuid-1")]
        mock_result = MagicMock()
        mock_result.scalars.return_value.all.return_value = mock_checkpoints
        mock_session.execute = AsyncMock(return_value=mock_result)

        result = await repository.get_checkpoints_for_flow(
            "flow-123", group_id="group-1"
        )

        assert len(result) == 1

    @pytest.mark.asyncio
    async def test_get_checkpoints_with_status_filter(self, repository, mock_session):
        """Test getting checkpoints with status filtering."""
        mock_checkpoints = [MagicMock(id=1, checkpoint_status="resumed")]
        mock_result = MagicMock()
        mock_result.scalars.return_value.all.return_value = mock_checkpoints
        mock_session.execute = AsyncMock(return_value=mock_result)

        result = await repository.get_checkpoints_for_flow(
            "flow-123", status_filter="resumed"
        )

        assert len(result) == 1

    @pytest.mark.asyncio
    async def test_get_checkpoints_no_filter(self, repository, mock_session):
        """Test getting all checkpoints without status filter."""
        mock_checkpoints = [
            MagicMock(checkpoint_status="active"),
            MagicMock(checkpoint_status="resumed"),
            MagicMock(checkpoint_status="expired"),
        ]
        mock_result = MagicMock()
        mock_result.scalars.return_value.all.return_value = mock_checkpoints
        mock_session.execute = AsyncMock(return_value=mock_result)

        result = await repository.get_checkpoints_for_flow(
            "flow-123", status_filter=None
        )

        assert len(result) == 3


class TestUpdateCheckpointStatus:
    """Tests for update_checkpoint_status method."""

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
    async def test_update_checkpoint_status_success(self, repository, mock_session):
        """Test successful checkpoint status update."""
        mock_execution = MagicMock()
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = mock_execution
        mock_session.execute = AsyncMock(return_value=mock_result)

        result = await repository.update_checkpoint_status(1, "resumed")

        assert result is True
        assert mock_execution.checkpoint_status == "resumed"
        mock_session.flush.assert_called_once()

    @pytest.mark.asyncio
    async def test_update_checkpoint_status_with_group(self, repository, mock_session):
        """Test checkpoint status update with group filtering."""
        mock_execution = MagicMock()
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = mock_execution
        mock_session.execute = AsyncMock(return_value=mock_result)

        result = await repository.update_checkpoint_status(
            1, "expired", group_id="group-1"
        )

        assert result is True

    @pytest.mark.asyncio
    async def test_update_checkpoint_status_not_found(self, repository, mock_session):
        """Test update when execution not found."""
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = None
        mock_session.execute = AsyncMock(return_value=mock_result)

        result = await repository.update_checkpoint_status(999, "resumed")

        assert result is False


class TestSetCheckpointInfo:
    """Tests for set_checkpoint_info method."""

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
    async def test_set_checkpoint_info_success(self, repository, mock_session):
        """Test successful checkpoint info setting."""
        mock_execution = MagicMock()
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = mock_execution
        mock_session.execute = AsyncMock(return_value=mock_result)

        result = await repository.set_checkpoint_info(
            execution_id=1,
            flow_uuid="flow-uuid-123",
            checkpoint_status="active",
            checkpoint_method="method_name",
        )

        assert result is True
        assert mock_execution.flow_uuid == "flow-uuid-123"
        assert mock_execution.checkpoint_status == "active"
        assert mock_execution.checkpoint_method == "method_name"

    @pytest.mark.asyncio
    async def test_set_checkpoint_info_not_found(self, repository, mock_session):
        """Test setting checkpoint info when execution not found."""
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = None
        mock_session.execute = AsyncMock(return_value=mock_result)

        result = await repository.set_checkpoint_info(999, "flow-uuid")

        assert result is False


class TestErrorHandling:
    """Tests for error handling across repository methods."""

    @pytest.fixture
    def mock_session(self):
        """Create mock async session."""
        session = MagicMock(spec=AsyncSession)
        session.execute = AsyncMock()
        session.rollback = AsyncMock()
        return session

    @pytest.fixture
    def repository(self, mock_session):
        """Create repository with mock session."""
        return ExecutionHistoryRepository(mock_session)

    @pytest.mark.asyncio
    async def test_delete_execution_rollback_on_error(self, mock_session):
        """Test rollback on deletion error with commit=True."""
        # Create mock that will fail
        mock_find_result = MagicMock()
        mock_find_result.scalars.return_value.first.return_value = MagicMock(
            id=1, job_id="job-1"
        )
        mock_session.execute = AsyncMock(
            side_effect=[mock_find_result, Exception("DB Error")]
        )

        repo = ExecutionHistoryRepository(mock_session)

        with pytest.raises(Exception, match="DB Error"):
            await repo._delete_execution_with_session(mock_session, 1, commit=True)

        mock_session.rollback.assert_called_once()

    @pytest.mark.asyncio
    async def test_get_checkpoints_error_handling(self, repository, mock_session):
        """Test error handling in get_checkpoints_for_flow."""
        mock_session.execute = AsyncMock(side_effect=Exception("Query failed"))

        with pytest.raises(Exception, match="Query failed"):
            await repository.get_checkpoints_for_flow("flow-123")

    @pytest.mark.asyncio
    async def test_update_checkpoint_status_error_handling(
        self, repository, mock_session
    ):
        """Test error handling in update_checkpoint_status."""
        mock_session.execute = AsyncMock(side_effect=Exception("Update failed"))

        result = await repository.update_checkpoint_status(1, "resumed")

        assert result is False

    @pytest.mark.asyncio
    async def test_set_checkpoint_info_error_handling(self, repository, mock_session):
        """Test error handling in set_checkpoint_info."""
        mock_session.execute = AsyncMock(side_effect=Exception("DB error"))

        result = await repository.set_checkpoint_info(1, "uuid")

        assert result is False
