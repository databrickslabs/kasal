"""KasalExecutionService in-memory tracking: lookup, status updates, cancellation and cleanup."""

from datetime import datetime
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.models.execution_status import ExecutionStatus
from src.services.execution.kasal_service import (
    KasalExecutionService,
    _active_tasks,
    executions,
)


class TestGetExecution:
    """Tests for get_execution static method."""

    def test_get_execution_found(self):
        """Test getting existing execution."""
        execution_id = "test-exec-1"
        executions[execution_id] = {"status": "RUNNING", "created_at": datetime.now()}

        result = KasalExecutionService.get_execution(execution_id)

        assert result is not None
        assert result["status"] == "RUNNING"

        # Clean up
        del executions[execution_id]

    def test_get_execution_not_found(self):
        """Test getting non-existent execution."""
        result = KasalExecutionService.get_execution("non-existent")
        assert result is None


class TestAddExecutionToMemory:
    """Tests for add_execution_to_memory static method."""

    def test_add_execution_to_memory(self):
        """Test adding execution to memory."""
        execution_id = "mem-exec-1"

        KasalExecutionService.add_execution_to_memory(
            execution_id=execution_id, status="PENDING", run_name="Test Run"
        )

        assert execution_id in executions
        assert executions[execution_id]["status"] == "PENDING"
        assert executions[execution_id]["run_name"] == "Test Run"

        # Clean up
        del executions[execution_id]

    def test_add_execution_with_timestamp(self):
        """Test adding execution with custom timestamp."""
        execution_id = "mem-exec-2"
        custom_time = datetime(2024, 1, 1, 12, 0, 0)

        KasalExecutionService.add_execution_to_memory(
            execution_id=execution_id,
            status="RUNNING",
            run_name="Test Run 2",
            created_at=custom_time,
        )

        assert executions[execution_id]["created_at"] == custom_time

        # Clean up
        del executions[execution_id]


class TestUpdateExecutionStatus:
    """Tests for update_execution_status method."""

    @pytest.fixture
    def service(self):
        """Create service instance."""
        return KasalExecutionService()

    @pytest.mark.asyncio
    async def test_update_execution_status_in_memory_non_terminal(self, service):
        """Test updating execution status in memory with non-terminal status."""
        execution_id = "status-exec-1"
        executions[execution_id] = {"status": "PENDING", "created_at": datetime.now()}

        with patch(
            "src.services.execution.kasal_service.ExecutionStatusService"
        ) as mock_status:
            mock_status.update_status = AsyncMock()

            await service.update_execution_status(
                execution_id=execution_id,
                status=ExecutionStatus.RUNNING,
                message="Execution running",
                result=None,
            )

        # Non-terminal status should keep the entry in memory
        assert execution_id in executions
        assert executions[execution_id]["status"] == ExecutionStatus.RUNNING.value

        # Clean up
        del executions[execution_id]

    @pytest.mark.asyncio
    async def test_update_execution_status_terminal_cleans_up(self, service):
        """Test that terminal status removes entry from in-memory executions."""
        execution_id = "status-exec-terminal"
        executions[execution_id] = {"status": "RUNNING", "created_at": datetime.now()}

        with patch(
            "src.services.execution.kasal_service.ExecutionStatusService"
        ) as mock_status:
            mock_status.update_status = AsyncMock()

            await service.update_execution_status(
                execution_id=execution_id,
                status=ExecutionStatus.COMPLETED,
                message="Execution completed",
                result={"output": "test"},
            )

        # Terminal status should remove entry from memory after DB persist
        assert execution_id not in executions

    @pytest.mark.asyncio
    async def test_update_execution_status_all_terminal_statuses_clean_up(
        self, service
    ):
        """Test that all terminal statuses clean up in-memory entries."""
        terminal_statuses = [
            ExecutionStatus.COMPLETED,
            ExecutionStatus.FAILED,
            ExecutionStatus.STOPPED,
            ExecutionStatus.CANCELLED,
            ExecutionStatus.REJECTED,
        ]
        for terminal_status in terminal_statuses:
            execution_id = f"terminal-{terminal_status.value}"
            executions[execution_id] = {
                "status": "RUNNING",
                "created_at": datetime.now(),
            }

            with patch(
                "src.services.execution.kasal_service.ExecutionStatusService"
            ) as mock_status:
                mock_status.update_status = AsyncMock()

                await service.update_execution_status(
                    execution_id=execution_id,
                    status=terminal_status,
                    message=f"Status: {terminal_status.value}",
                )

            assert (
                execution_id not in executions
            ), f"Expected {execution_id} to be removed for terminal status {terminal_status.value}"

    @pytest.mark.asyncio
    async def test_update_execution_status_not_in_memory(self, service):
        """Test updating status when execution not in memory."""
        execution_id = "not-in-mem"

        with patch(
            "src.services.execution.kasal_service.ExecutionStatusService"
        ) as mock_status:
            mock_status.update_status = AsyncMock()

            # Should not raise, just update database
            await service.update_execution_status(
                execution_id=execution_id,
                status=ExecutionStatus.FAILED,
                message="Failed",
            )

            mock_status.update_status.assert_called_once()

        # Should still not be in memory (pop on non-existent key is safe)
        assert execution_id not in executions


class TestCancelExecution:
    """Tests for cancel_execution method."""

    @pytest.fixture
    def service(self):
        """Create service instance."""
        return KasalExecutionService()

    @pytest.mark.asyncio
    async def test_cancel_execution_success(self, service):
        """Test successful execution cancellation."""
        execution_id = "cancel-exec-1"
        executions[execution_id] = {"status": "RUNNING", "created_at": datetime.now()}

        mock_engine = MagicMock()
        mock_engine.cancel_execution = AsyncMock(return_value=True)

        with patch(
            "src.services.execution.kasal_service.EngineFactory"
        ) as mock_factory:
            mock_factory.get_engine = AsyncMock(return_value=mock_engine)

            result = await service.cancel_execution(execution_id)

        assert result is True
        mock_engine.cancel_execution.assert_called_once_with(execution_id)

        # Clean up
        del executions[execution_id]

    @pytest.mark.asyncio
    async def test_cancel_execution_not_found(self, service):
        """Test cancelling non-existent execution."""
        result = await service.cancel_execution("non-existent")
        assert result is False

    @pytest.mark.asyncio
    async def test_cancel_execution_no_engine(self, service):
        """Test cancellation when engine not available."""
        execution_id = "cancel-exec-2"
        executions[execution_id] = {"status": "RUNNING", "created_at": datetime.now()}

        with patch(
            "src.services.execution.kasal_service.EngineFactory"
        ) as mock_factory:
            mock_factory.get_engine = AsyncMock(return_value=None)

            result = await service.cancel_execution(execution_id)

        assert result is False

        # Clean up
        del executions[execution_id]


class TestGetExecutionStatus:
    """Tests for get_execution_status method."""

    @pytest.fixture
    def service(self):
        """Create service instance."""
        return KasalExecutionService()

    @pytest.mark.asyncio
    async def test_get_execution_status_terminal(self, service):
        """Test getting terminal status from memory."""
        execution_id = "status-get-1"
        executions[execution_id] = {
            "status": ExecutionStatus.COMPLETED.value,
            "result": {"output": "test"},
            "created_at": datetime.now(),
        }

        result = await service.get_execution_status(execution_id)

        assert result["status"] == ExecutionStatus.COMPLETED.value

        # Clean up
        del executions[execution_id]

    @pytest.mark.asyncio
    async def test_get_execution_status_from_engine(self, service):
        """Test getting status from engine for running execution."""
        execution_id = "status-get-2"
        executions[execution_id] = {
            "status": ExecutionStatus.RUNNING.value,
            "created_at": datetime.now(),
        }

        mock_engine = MagicMock()
        mock_engine.get_execution_status = AsyncMock(
            return_value={"status": "RUNNING", "progress": 50}
        )

        with patch(
            "src.services.execution.kasal_service.EngineFactory"
        ) as mock_factory:
            mock_factory.get_engine = AsyncMock(return_value=mock_engine)

            result = await service.get_execution_status(execution_id)

        assert result is not None

        # Clean up
        del executions[execution_id]


class TestMemoryCleanup:
    """Tests for memory management."""

    def test_executions_dict_exists(self):
        """Test that global executions dict exists."""
        assert executions is not None
        assert isinstance(executions, dict)

    def test_active_tasks_set_exists(self):
        """Test that global active tasks set exists."""
        assert _active_tasks is not None
        assert isinstance(_active_tasks, set)
