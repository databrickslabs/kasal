"""ExecutionHistoryService deletion (all, one, by job id) and checkpoint updates."""

import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest


class TestDeleteAllExecutions:
    """Tests for delete_all_executions method."""

    @pytest.fixture
    def mock_session(self):
        session = AsyncMock()
        session.execute = AsyncMock()
        return session

    @pytest.fixture
    def mock_history_repo(self):
        return AsyncMock()

    @pytest.fixture
    def mock_logs_repo(self):
        return AsyncMock()

    @pytest.fixture
    def service(self, mock_session, mock_history_repo, mock_logs_repo):
        from src.services.execution.history import ExecutionHistoryService

        return ExecutionHistoryService(
            session=mock_session,
            execution_history_repository=mock_history_repo,
            execution_logs_repository=mock_logs_repo,
        )

    @pytest.mark.asyncio
    async def test_delete_all_executions_success(
        self, service, mock_history_repo, mock_session
    ):
        """Test successful deletion of all executions."""
        mock_history_repo.delete_all_executions = AsyncMock(
            return_value={
                "run_count": 5,
                "task_status_count": 10,
                "error_trace_count": 2,
            }
        )

        with (
            patch("src.services.trace.ExecutionTraceService") as mock_trace_service,
            patch(
                "src.services.execution.logs.writer.ExecutionLogsService"
            ) as mock_logs_service,
            patch(
                "src.services.execution.run_records.RunRecordService"
            ) as mock_exec_service,
        ):
            mock_trace_instance = MagicMock()
            mock_trace_instance.repository = MagicMock()
            mock_trace_instance.repository.delete_all = AsyncMock(return_value=3)
            mock_trace_service.return_value = mock_trace_instance

            mock_logs_instance = MagicMock()
            mock_logs_instance.delete_all_logs = AsyncMock(return_value=5)
            mock_logs_service.return_value = mock_logs_instance

            mock_exec_service.executions = {}

            result = await service.delete_all_executions()

            assert result.success is True

    @pytest.mark.asyncio
    async def test_delete_all_executions_with_group_ids(
        self, service, mock_history_repo, mock_session
    ):
        """Test deletion with group filtering."""
        group_ids = [str(uuid.uuid4())]
        job_id = str(uuid.uuid4())

        # Mock the session.execute to return job_ids
        mock_result = MagicMock()
        mock_result.fetchall.return_value = [(job_id,)]
        mock_session.execute = AsyncMock(return_value=mock_result)

        mock_history_repo.delete_all_executions = AsyncMock(
            return_value={
                "run_count": 1,
                "task_status_count": 2,
                "error_trace_count": 1,
            }
        )

        with (
            patch("src.services.trace.ExecutionTraceService") as mock_trace_service,
            patch(
                "src.services.execution.logs.writer.ExecutionLogsService"
            ) as mock_logs_service,
            patch(
                "src.services.execution.run_records.RunRecordService"
            ) as mock_exec_service,
        ):
            mock_trace_instance = MagicMock()
            mock_trace_instance.repository = MagicMock()
            mock_trace_instance.repository.delete_by_job_id = AsyncMock(return_value=1)
            mock_trace_service.return_value = mock_trace_instance

            mock_logs_instance = MagicMock()
            mock_logs_instance.delete_by_execution_id = AsyncMock(return_value=1)
            mock_logs_service.return_value = mock_logs_instance

            mock_exec_service.executions = {}

            result = await service.delete_all_executions(group_ids=group_ids)

            assert result.success is True

    @pytest.mark.asyncio
    async def test_delete_all_executions_no_executions_found(
        self, service, mock_history_repo, mock_session
    ):
        """Test deletion when no executions found for groups."""
        group_ids = [str(uuid.uuid4())]

        mock_history_repo.get_job_ids_for_groups = AsyncMock(return_value=[])

        result = await service.delete_all_executions(group_ids=group_ids)

        assert result.success is True
        assert "No executions found" in result.message

    @pytest.mark.asyncio
    async def test_deleting_runs_also_deletes_the_recipes_distilled_from_them(
        self, service, mock_history_repo, mock_session
    ):
        """A recipe outliving its runs points at a job_id that no longer exists
        and keeps feeding exemplars from crews the user believes they erased."""
        group_ids = [str(uuid.uuid4())]
        mock_result = MagicMock()
        mock_result.fetchall.return_value = [(str(uuid.uuid4()),)]
        mock_session.execute = AsyncMock(return_value=mock_result)
        mock_history_repo.delete_all_executions = AsyncMock(
            return_value={
                "run_count": 1,
                "task_status_count": 0,
                "error_trace_count": 0,
            }
        )

        with (
            patch("src.services.trace.ExecutionTraceService") as mock_trace_service,
            patch(
                "src.services.execution.logs.writer.ExecutionLogsService"
            ) as mock_logs_service,
            patch("src.services.recipes.recipes.WorkflowRecipeService") as mock_recipes,
            patch(
                "src.services.execution.run_records.RunRecordService"
            ) as mock_exec_service,
        ):
            trace_instance = MagicMock()
            trace_instance.repository = MagicMock()
            trace_instance.repository.delete_by_job_id = AsyncMock(return_value=1)
            mock_trace_service.return_value = trace_instance

            logs_instance = MagicMock()
            logs_instance.delete_by_execution_id = AsyncMock(return_value=1)
            mock_logs_service.return_value = logs_instance

            recipe_instance = MagicMock()
            recipe_instance.delete_for_groups = AsyncMock(
                return_value={"recipe_count": 4, "trial_count": 9}
            )
            mock_recipes.return_value = recipe_instance
            mock_exec_service.executions = {}

            result = await service.delete_all_executions(group_ids=group_ids)

        recipe_instance.delete_for_groups.assert_awaited_once_with(group_ids)
        assert "4 recipes" in result.message
        assert "9 recipe trials" in result.message

    @pytest.mark.asyncio
    async def test_recipes_are_cleared_even_when_no_runs_remain(
        self, service, mock_session
    ):
        """A library left behind by an earlier delete must still be clearable —
        the early return for "no executions" used to skip it."""
        group_ids = [str(uuid.uuid4())]
        mock_result = MagicMock()
        mock_result.fetchall.return_value = []
        mock_session.execute = AsyncMock(return_value=mock_result)

        with patch(
            "src.services.recipes.recipes.WorkflowRecipeService"
        ) as mock_recipes:
            recipe_instance = MagicMock()
            recipe_instance.delete_for_groups = AsyncMock(
                return_value={"recipe_count": 2, "trial_count": 0}
            )
            mock_recipes.return_value = recipe_instance

            result = await service.delete_all_executions(group_ids=group_ids)

        recipe_instance.delete_for_groups.assert_awaited_once_with(group_ids)
        assert "2 recipes" in result.message


class TestDeleteExecution:
    """Tests for delete_execution method."""

    @pytest.fixture
    def mock_session(self):
        return AsyncMock()

    @pytest.fixture
    def mock_history_repo(self):
        return AsyncMock()

    @pytest.fixture
    def mock_logs_repo(self):
        return AsyncMock()

    @pytest.fixture
    def service(self, mock_session, mock_history_repo, mock_logs_repo):
        from src.services.execution.history import ExecutionHistoryService

        return ExecutionHistoryService(
            session=mock_session,
            execution_history_repository=mock_history_repo,
            execution_logs_repository=mock_logs_repo,
        )

    @pytest.mark.asyncio
    async def test_delete_execution_success(self, service, mock_history_repo):
        """Test successful deletion of a single execution."""
        job_id = str(uuid.uuid4())

        mock_run = MagicMock()
        mock_run.job_id = job_id

        mock_history_repo.get_execution_by_id = AsyncMock(return_value=mock_run)
        mock_history_repo.delete_execution = AsyncMock(
            return_value={"task_status_count": 2, "error_trace_count": 1}
        )

        with (
            patch("src.services.trace.ExecutionTraceService") as mock_trace_service,
            patch(
                "src.services.execution.logs.writer.ExecutionLogsService"
            ) as mock_logs_service,
            patch(
                "src.services.execution.run_records.RunRecordService"
            ) as mock_exec_service,
        ):
            mock_trace_instance = MagicMock()
            mock_trace_instance.repository = MagicMock()
            mock_trace_instance.repository.delete_by_job_id = AsyncMock(return_value=1)
            mock_trace_service.return_value = mock_trace_instance

            mock_logs_instance = MagicMock()
            mock_logs_instance.delete_by_execution_id = AsyncMock(return_value=1)
            mock_logs_service.return_value = mock_logs_instance

            mock_exec_service.executions = {}

            result = await service.delete_execution(1)

            assert result.success is True

    @pytest.mark.asyncio
    async def test_delete_execution_not_found(self, service, mock_history_repo):
        """Test deletion of non-existent execution."""
        mock_history_repo.get_execution_by_id = AsyncMock(return_value=None)

        result = await service.delete_execution(999)

        assert result is None


class TestDeleteExecutionByJobId:
    """Tests for delete_execution_by_job_id method."""

    @pytest.fixture
    def mock_session(self):
        return AsyncMock()

    @pytest.fixture
    def mock_history_repo(self):
        return AsyncMock()

    @pytest.fixture
    def mock_logs_repo(self):
        return AsyncMock()

    @pytest.fixture
    def service(self, mock_session, mock_history_repo, mock_logs_repo):
        from src.services.execution.history import ExecutionHistoryService

        return ExecutionHistoryService(
            session=mock_session,
            execution_history_repository=mock_history_repo,
            execution_logs_repository=mock_logs_repo,
        )

    @pytest.mark.asyncio
    async def test_delete_execution_by_job_id_success(self, service, mock_history_repo):
        """Test successful deletion by job_id."""
        job_id = str(uuid.uuid4())

        mock_run = MagicMock()
        mock_run.id = 1

        mock_history_repo.get_execution_by_job_id = AsyncMock(return_value=mock_run)
        mock_history_repo.delete_execution_by_job_id = AsyncMock(
            return_value={"task_status_count": 2, "error_trace_count": 1}
        )

        with (
            patch("src.services.trace.ExecutionTraceService") as mock_trace_service,
            patch(
                "src.services.execution.logs.writer.ExecutionLogsService"
            ) as mock_logs_service,
            patch(
                "src.services.execution.run_records.RunRecordService"
            ) as mock_exec_service,
        ):
            mock_trace_instance = MagicMock()
            mock_trace_instance.repository = MagicMock()
            mock_trace_instance.repository.delete_by_job_id = AsyncMock(return_value=1)
            mock_trace_service.return_value = mock_trace_instance

            mock_logs_instance = MagicMock()
            mock_logs_instance.delete_by_execution_id = AsyncMock(return_value=1)
            mock_logs_service.return_value = mock_logs_instance

            mock_exec_service.executions = {}

            result = await service.delete_execution_by_job_id(job_id)

            assert result.success is True

    @pytest.mark.asyncio
    async def test_delete_execution_by_job_id_not_found(
        self, service, mock_history_repo
    ):
        """Test deletion when job_id not found."""
        mock_history_repo.get_execution_by_job_id = AsyncMock(return_value=None)

        result = await service.delete_execution_by_job_id("nonexistent")

        assert result is None


class TestCheckpointMethods:
    """Tests for checkpoint-related methods."""

    @pytest.fixture
    def mock_session(self):
        session = AsyncMock()
        session.commit = AsyncMock()
        return session

    @pytest.fixture
    def mock_history_repo(self):
        return AsyncMock()

    @pytest.fixture
    def mock_logs_repo(self):
        return AsyncMock()

    @pytest.fixture
    def service(self, mock_session, mock_history_repo, mock_logs_repo):
        from src.services.execution.history import ExecutionHistoryService

        return ExecutionHistoryService(
            session=mock_session,
            execution_history_repository=mock_history_repo,
            execution_logs_repository=mock_logs_repo,
        )

    @pytest.mark.asyncio
    async def test_get_checkpoints_for_flow(self, service, mock_history_repo):
        """Test getting checkpoints for a flow."""
        flow_id = str(uuid.uuid4())
        mock_checkpoint = MagicMock()
        mock_history_repo.get_checkpoints_for_flow = AsyncMock(
            return_value=[mock_checkpoint]
        )

        result = await service.get_checkpoints_for_flow(flow_id)

        assert len(result) == 1

    @pytest.mark.asyncio
    async def test_expire_checkpoint(self, service, mock_history_repo):
        """Test expiring a checkpoint."""
        mock_history_repo.update_checkpoint_status = AsyncMock(return_value=True)

        result = await service.expire_checkpoint(1)

        assert result is True
        mock_history_repo.update_checkpoint_status.assert_called_once_with(
            execution_id=1, status="expired", group_id=None
        )

    @pytest.mark.asyncio
    async def test_set_checkpoint_active(
        self, service, mock_history_repo, mock_session
    ):
        """Test setting checkpoint as active."""
        flow_uuid = str(uuid.uuid4())
        mock_history_repo.set_checkpoint_info = AsyncMock(return_value=True)

        result = await service.set_checkpoint_active(1, flow_uuid, "method_name")

        assert result is True
        mock_session.commit.assert_called_once()
