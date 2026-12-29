"""ExecutionService status reads and updates, in-memory executions and listing."""

import uuid
from datetime import UTC, datetime
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.schemas.execution import ExecutionStatus
from src.services.execution.service import ExecutionService


class TestExecutionServiceStatus:
    """ExecutionService status reads and updates."""

    @pytest.mark.asyncio
    async def test_get_execution_status_success(self, mock_group_context):
        """Test successful execution status retrieval via instance method."""
        execution_id = "test-exec-789"

        # Mock execution history repository
        mock_execution = MagicMock()
        mock_execution.status = ExecutionStatus.COMPLETED.value
        mock_execution.created_at = datetime.now(UTC)
        mock_execution.result = {"output": "success"}
        mock_execution.run_name = "Test Run"
        mock_execution.error = None
        mock_execution.mlflow_trace_id = None
        mock_execution.mlflow_experiment_name = None
        mock_execution.mlflow_evaluation_run_id = None
        mock_execution.completed_at = datetime.now(UTC)
        mock_execution.execution_type = "crew"

        mock_session = AsyncMock()

        # get_execution_status reads a LIGHTWEIGHT SUMMARY row first, and only
        # fetches the full row (which carries the result/inputs JSON blobs) once
        # the status is terminal. Mocking only get_execution_by_job_id, as this
        # test used to, left the summary call returning a bare MagicMock: awaiting
        # it raised TypeError, the method's except caught it, and the assertion
        # blew up on `None[...]` rather than reporting the real mismatch.
        with patch(
            "src.repositories.execution_history_repository.ExecutionHistoryRepository"
        ) as mock_repo_class:
            mock_repo = MagicMock()
            mock_repo.get_execution_summary_by_job_id = AsyncMock(
                return_value=mock_execution
            )
            mock_repo.get_execution_by_job_id = AsyncMock(return_value=mock_execution)
            mock_repo_class.return_value = mock_repo

            service = ExecutionService(session=mock_session)
            result = await service.get_execution_status(
                execution_id, mock_group_context.group_ids
            )

            assert result["execution_id"] == execution_id
            assert result["status"] == ExecutionStatus.COMPLETED.value
            assert result["result"] == {"output": "success"}
            assert result["run_name"] == "Test Run"
            assert result["error"] is None
            # Terminal status, so the full row WAS fetched for the result blob.
            mock_repo.get_execution_by_job_id.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_get_execution_status_running_skips_full_row_fetch(
        self, mock_group_context
    ):
        """An in-flight run is answered from the summary row alone.

        This is the point of the two-step read: polling a RUNNING execution must
        not drag the result/inputs JSON blobs back on every request.
        """
        mock_execution = MagicMock()
        mock_execution.status = ExecutionStatus.RUNNING.value
        mock_execution.created_at = datetime.now(UTC)
        mock_execution.completed_at = None
        mock_execution.run_name = "Test Run"
        mock_execution.error = None
        mock_execution.execution_type = "crew"
        mock_execution.mlflow_trace_id = None
        mock_execution.mlflow_experiment_name = None
        mock_execution.mlflow_evaluation_run_id = None

        with patch(
            "src.repositories.execution_history_repository.ExecutionHistoryRepository"
        ) as mock_repo_class:
            mock_repo = MagicMock()
            mock_repo.get_execution_summary_by_job_id = AsyncMock(
                return_value=mock_execution
            )
            mock_repo.get_execution_by_job_id = AsyncMock()
            mock_repo_class.return_value = mock_repo

            service = ExecutionService(session=AsyncMock())
            result = await service.get_execution_status(
                "test-exec-running", mock_group_context.group_ids
            )

            assert result["status"] == ExecutionStatus.RUNNING.value
            mock_repo.get_execution_by_job_id.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_get_execution_status_not_found(self):
        """Test execution status retrieval when execution not found."""
        execution_id = "non-existent"
        mock_session = AsyncMock()

        with patch(
            "src.repositories.execution_history_repository.ExecutionHistoryRepository"
        ) as mock_repo_class:
            mock_repo = MagicMock()
            mock_repo.get_execution_by_job_id = AsyncMock(return_value=None)
            mock_repo_class.return_value = mock_repo

            service = ExecutionService(session=mock_session)
            result = await service.get_execution_status(execution_id)

            assert result is None

    @pytest.mark.asyncio
    async def test_get_execution_status_no_session(self):
        """Test execution status retrieval when no session available."""
        service = ExecutionService(session=None)
        result = await service.get_execution_status("some-id")
        assert result is None

    @pytest.mark.asyncio
    async def test_get_execution_status_exception(self):
        """Test execution status retrieval with exception handling."""
        execution_id = "error-exec"
        mock_session = AsyncMock()

        with patch(
            "src.repositories.execution_history_repository.ExecutionHistoryRepository"
        ) as mock_repo_class:
            mock_repo = MagicMock()
            mock_repo.get_execution_by_job_id = AsyncMock(
                side_effect=Exception("Database error")
            )
            mock_repo_class.return_value = mock_repo

            service = ExecutionService(session=mock_session)
            result = await service.get_execution_status(execution_id)

            assert result is None

    @pytest.mark.asyncio
    async def test_update_execution_status_method(self):
        """Test execution status update method."""
        execution_id = "test-update-exec"
        status = "COMPLETED"
        result = {"output": "success"}

        with patch(
            "src.services.execution.status.ExecutionStatusService"
        ) as mock_status_service:
            mock_status_service.update_status = AsyncMock(return_value=True)

            await ExecutionService._update_execution_status(
                execution_id, status, result
            )

            mock_status_service.update_status.assert_called_once_with(
                job_id=execution_id,
                status=status,
                message=f"Status updated to {status}",
                result=result,
            )

    @pytest.mark.asyncio
    async def test_update_execution_status_failure(self):
        """Test execution status update with failure."""
        execution_id = "test-update-fail"
        status = "FAILED"

        with patch(
            "src.services.execution.status.ExecutionStatusService"
        ) as mock_status_service:
            mock_status_service.update_status = AsyncMock(return_value=False)

            await ExecutionService._update_execution_status(execution_id, status)

            mock_status_service.update_status.assert_called_once()

    @pytest.mark.asyncio
    async def test_update_execution_status_exception(self):
        """Test execution status update with exception."""
        execution_id = "test-update-exception"
        status = "COMPLETED"

        with patch(
            "src.services.execution.status.ExecutionStatusService"
        ) as mock_status_service:
            mock_status_service.update_status = AsyncMock(
                side_effect=Exception("Update failed")
            )

            # Should not raise exception, should handle gracefully
            await ExecutionService._update_execution_status(execution_id, status)


class TestExecutionServiceMemoryAndListing:
    """ExecutionService in-memory executions, database sanitizing and listing."""

    def test_get_execution_from_memory(self):
        """Test getting execution from memory."""
        # Setup test data
        execution_id = "test-exec-123"
        test_data = {"status": "running", "result": None}
        ExecutionService.executions[execution_id] = test_data

        # Test retrieval
        result = ExecutionService.get_execution(execution_id)

        assert result == test_data

        # Test non-existent execution
        result = ExecutionService.get_execution("non-existent")
        assert result is None

        # Cleanup
        del ExecutionService.executions[execution_id]

    def test_add_execution_to_memory(self):
        """Test adding execution to memory."""
        execution_id = "test-exec-456"
        status = "RUNNING"
        run_name = "Test Run"
        created_at = datetime.now()

        ExecutionService.add_execution_to_memory(
            execution_id, status, run_name, created_at
        )

        stored_data = ExecutionService.executions[execution_id]
        assert stored_data["execution_id"] == execution_id
        assert stored_data["status"] == status
        assert stored_data["run_name"] == run_name
        assert stored_data["created_at"] == created_at
        assert stored_data["output"] == ""

        # Cleanup
        del ExecutionService.executions[execution_id]

    @pytest.mark.asyncio
    async def test_add_execution_to_memory_with_default_created_at(self):
        """Test adding execution to memory with default created_at."""
        execution_id = "test-default-time"
        status = "RUNNING"
        run_name = "Default Time Test"

        # Call without created_at to use default
        ExecutionService.add_execution_to_memory(execution_id, status, run_name)

        stored_data = ExecutionService.executions[execution_id]
        assert stored_data["execution_id"] == execution_id
        assert stored_data["status"] == status
        assert stored_data["run_name"] == run_name
        assert stored_data["created_at"] is not None  # Should have default value
        assert stored_data["output"] == ""

        # Cleanup
        del ExecutionService.executions[execution_id]

    def test_sanitize_for_database(self):
        """Test data sanitization for database storage."""
        test_uuid = uuid.uuid4()
        test_data = {
            "string_field": "test string",
            "dict_field": {"nested": "value"},
            "list_field": [1, 2, {"nested_dict": "in_list"}],
            "none_field": None,
            "bool_field": True,
            "uuid_field": test_uuid,
            "non_serializable": object(),  # This should be converted to string
        }

        sanitized = ExecutionService.sanitize_for_database(test_data)

        # Check that dict fields are recursively sanitized
        assert isinstance(sanitized["dict_field"], dict)
        assert sanitized["dict_field"]["nested"] == "value"

        # Check that list fields with nested dicts are properly handled
        assert isinstance(sanitized["list_field"], list)
        assert sanitized["list_field"][0] == 1
        assert sanitized["list_field"][1] == 2
        assert isinstance(sanitized["list_field"][2], dict)

        # Check that UUID is converted to string
        assert sanitized["uuid_field"] == str(test_uuid)

        # Check that non-serializable objects are converted to string
        assert isinstance(sanitized["non_serializable"], str)

        # Check that other fields remain unchanged
        assert sanitized["string_field"] == "test string"
        assert sanitized["none_field"] is None
        assert sanitized["bool_field"] is True

    @pytest.mark.asyncio
    async def test_list_executions_success(self):
        """Test successful execution listing."""
        mock_session = AsyncMock()
        # Clear any existing executions first
        ExecutionService.executions.clear()

        mock_executions = [MagicMock(), MagicMock()]
        mock_executions[0].job_id = "exec-1"
        mock_executions[0].status = ExecutionStatus.COMPLETED.value
        mock_executions[0].created_at = datetime.now(UTC)
        mock_executions[0].run_name = "Test Run 1"
        mock_executions[0].result = {"output": "result1"}
        mock_executions[0].error = None
        mock_executions[0].group_email = "test@example.com"
        mock_executions[0].group_id = "group-1"
        mock_executions[0].inputs = {}
        mock_executions[0].flow_id = None

        mock_executions[1].job_id = "exec-2"
        mock_executions[1].status = ExecutionStatus.RUNNING.value
        mock_executions[1].created_at = datetime.now(UTC)
        mock_executions[1].run_name = "Test Run 2"
        mock_executions[1].result = None
        mock_executions[1].error = None
        mock_executions[1].group_email = "test@example.com"
        mock_executions[1].group_id = "group-1"
        mock_executions[1].inputs = {}
        mock_executions[1].flow_id = None

        with patch(
            "src.repositories.execution_repository.ExecutionRepository"
        ) as mock_repo_class:
            mock_repo = MagicMock()
            mock_repo.get_execution_history = AsyncMock(
                return_value=(mock_executions, len(mock_executions))
            )
            mock_repo.get_execution_summaries = AsyncMock(return_value=mock_executions)
            mock_repo_class.return_value = mock_repo

            service = ExecutionService(session=mock_session)
            result = await service.list_executions(["group-1"])

            assert len(result) == 2
            assert result[0]["execution_id"] == "exec-1"
            assert result[0]["status"] == ExecutionStatus.COMPLETED.value
            assert result[1]["execution_id"] == "exec-2"
            assert result[1]["status"] == ExecutionStatus.RUNNING.value
            # List rows are summaries: the payload stays on the detail endpoint.
            assert "result" not in result[0] and "inputs" not in result[0]
            mock_repo.get_execution_history.assert_not_called()

            full = await service.list_executions(["group-1"], include_payload=True)
            assert full[0]["result"] == {"output": "result1"}
            assert full[0]["inputs"] is None  # empty inputs are not masked

    @pytest.mark.asyncio
    async def test_list_executions_with_memory_executions(self):
        """Test execution listing includes both DB and memory executions."""
        mock_session = AsyncMock()
        # Clear and add some in-memory executions
        ExecutionService.executions.clear()
        ExecutionService.executions["mem-exec-1"] = {
            "execution_id": "mem-exec-1",
            "status": "RUNNING",
            "created_at": datetime.now(),
            "run_name": "Memory Exec",
            "output": "",
            "group_id": "group-1",
        }

        mock_db_execution = MagicMock()
        mock_db_execution.job_id = "db-exec-1"
        mock_db_execution.status = "COMPLETED"
        mock_db_execution.created_at = datetime.now(UTC)
        mock_db_execution.run_name = "DB Exec 1"
        mock_db_execution.result = {"output": "db result"}
        mock_db_execution.error = None
        mock_db_execution.group_email = "test@example.com"
        mock_db_execution.group_id = "group-1"
        mock_db_execution.inputs = {}
        mock_db_execution.flow_id = None

        with (
            patch(
                "src.repositories.execution_repository.ExecutionRepository"
            ) as mock_repo_class,
            patch(
                "src.services.execution.listing.ExecutionHistoryRepository"
            ) as history,
        ):
            history.return_value.get_execution_statuses_by_job_ids = AsyncMock(
                return_value=[]
            )
            mock_repo = MagicMock()
            mock_repo.get_execution_summaries = AsyncMock(
                return_value=[mock_db_execution]
            )
            mock_repo_class.return_value = mock_repo

            service = ExecutionService(session=mock_session)
            result = await service.list_executions(["group-1"])

            # Should have DB execution and memory execution not in DB
            assert len(result) == 2
            execution_ids = [r["execution_id"] for r in result]
            assert "db-exec-1" in execution_ids
            assert "mem-exec-1" in execution_ids

        # Cleanup
        ExecutionService.executions.clear()

    @pytest.mark.asyncio
    async def test_list_executions_no_session(self):
        """Test execution listing with no session falls back to memory."""
        ExecutionService.executions.clear()
        ExecutionService.executions["mem-only"] = {
            "execution_id": "mem-only",
            "status": "RUNNING",
            "created_at": datetime.now(),
            "run_name": "Memory Only",
            "output": "",
            "group_id": "group-1",
        }

        service = ExecutionService(session=None)
        result = await service.list_executions(["group-1"])

        assert len(result) == 1
        assert result[0]["execution_id"] == "mem-only"

        # Cleanup
        ExecutionService.executions.clear()
