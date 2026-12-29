"""FlowRunnerService execution lookups: one execution and the executions of a flow."""

import uuid
from datetime import datetime
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from src.schemas.flow_execution import FlowExecutionStatus
from src.services.flow_builder.flow_runner_service import FlowRunnerService


class TestGetFlowExecution:
    """Tests for get_flow_execution method."""

    @pytest.fixture
    def mock_session(self):
        """Create mock async session."""
        return MagicMock(spec=AsyncSession)

    @pytest.fixture
    def service(self, mock_session):
        """Create FlowRunnerService instance."""
        with patch(
            "src.services.flow_builder.flow_runner_service.FlowExecutionService"
        ) as mock_exec_svc:
            with patch("src.services.flow_builder.flow_runner_service.FlowRepository"):
                svc = FlowRunnerService(mock_session)
                svc.flow_execution_service = mock_exec_svc.return_value
                return svc

    @pytest.mark.asyncio
    async def test_get_flow_execution_found(self, service):
        """Test getting existing flow execution."""
        mock_execution = MagicMock()
        mock_execution.id = 1
        mock_execution.flow_id = uuid.uuid4()
        mock_execution.job_id = "job-123"
        mock_execution.status = FlowExecutionStatus.COMPLETED
        mock_execution.result = {"output": "test"}
        mock_execution.error = None
        mock_execution.created_at = datetime.now()
        mock_execution.updated_at = datetime.now()
        mock_execution.completed_at = datetime.now()

        service.flow_execution_service.get_execution = AsyncMock(
            return_value=mock_execution
        )
        service.flow_execution_service.get_node_executions = AsyncMock(return_value=[])

        result = await service.get_flow_execution(1)

        assert result["success"] is True
        assert result["execution"]["id"] == 1

    @pytest.mark.asyncio
    async def test_get_flow_execution_reads_only_real_columns(self, service):
        """The run is an ExecutionHistory row; it has no updated_at. Reading it
        raised AttributeError and every details request came back failed."""
        from src.models.execution_history import ExecutionHistory

        row = MagicMock(spec=ExecutionHistory)
        row.id = 1
        row.group_id = None
        service.flow_execution_service.get_execution = AsyncMock(return_value=row)
        service.flow_execution_service.get_node_executions = AsyncMock(return_value=[])

        result = await service.get_flow_execution(1)

        assert result["success"] is True, result

    @pytest.mark.asyncio
    async def test_get_flow_execution_not_found(self, service):
        """Test getting non-existent flow execution."""
        service.flow_execution_service.get_execution = AsyncMock(return_value=None)

        result = await service.get_flow_execution(999)

        assert result["success"] is False
        assert "not found" in result["error"]

    @pytest.mark.asyncio
    async def test_get_flow_execution_with_nodes(self, service):
        """Test getting execution with node executions."""
        mock_execution = MagicMock()
        mock_execution.id = 1
        mock_execution.flow_id = uuid.uuid4()
        mock_execution.job_id = "job-123"
        mock_execution.status = FlowExecutionStatus.COMPLETED
        mock_execution.result = {}
        mock_execution.error = None
        mock_execution.created_at = datetime.now()
        mock_execution.updated_at = datetime.now()
        mock_execution.completed_at = datetime.now()

        mock_node = MagicMock()
        mock_node.id = 1
        mock_node.node_id = "node-1"
        mock_node.status = "completed"
        mock_node.agent_id = "agent-1"
        mock_node.task_id = "task-1"
        mock_node.result = {"output": "node result"}
        mock_node.error = None
        mock_node.created_at = datetime.now()
        mock_node.updated_at = datetime.now()
        mock_node.completed_at = datetime.now()

        service.flow_execution_service.get_execution = AsyncMock(
            return_value=mock_execution
        )
        service.flow_execution_service.get_node_executions = AsyncMock(
            return_value=[mock_node]
        )

        result = await service.get_flow_execution(1)

        assert result["success"] is True
        assert len(result["execution"]["nodes"]) == 1
        assert result["execution"]["nodes"][0]["node_id"] == "node-1"

    @pytest.mark.asyncio
    async def test_get_flow_execution_error(self, service):
        """Test error handling in get_flow_execution."""
        service.flow_execution_service.get_execution = AsyncMock(
            side_effect=Exception("Database error")
        )

        result = await service.get_flow_execution(1)

        assert result["success"] is False
        assert "Database error" in result["error"]


class TestGetFlowExecutionsByFlow:
    """Tests for get_flow_executions_by_flow method."""

    @pytest.fixture
    def mock_session(self):
        """Create mock async session."""
        return MagicMock(spec=AsyncSession)

    @pytest.fixture
    def service(self, mock_session):
        """Create FlowRunnerService instance."""
        with patch(
            "src.services.flow_builder.flow_runner_service.FlowExecutionService"
        ) as mock_exec_svc:
            with patch("src.services.flow_builder.flow_runner_service.FlowRepository"):
                svc = FlowRunnerService(mock_session)
                svc.flow_execution_service = mock_exec_svc.return_value
                return svc

    @pytest.mark.asyncio
    async def test_get_flow_executions_success(self, service):
        """Test getting executions for a flow."""
        flow_id = uuid.uuid4()

        mock_exec1 = MagicMock()
        mock_exec1.id = 1
        mock_exec1.job_id = "job-1"
        mock_exec1.status = FlowExecutionStatus.COMPLETED
        mock_exec1.created_at = datetime.now()
        mock_exec1.completed_at = datetime.now()

        mock_exec2 = MagicMock()
        mock_exec2.id = 2
        mock_exec2.job_id = "job-2"
        mock_exec2.status = FlowExecutionStatus.RUNNING
        mock_exec2.created_at = datetime.now()
        mock_exec2.completed_at = None

        service.flow_execution_service.get_executions_by_flow = AsyncMock(
            return_value=[mock_exec1, mock_exec2]
        )

        result = await service.get_flow_executions_by_flow(flow_id)

        assert result["success"] is True
        assert result["flow_id"] == flow_id
        assert len(result["executions"]) == 2

    @pytest.mark.asyncio
    async def test_get_flow_executions_empty(self, service):
        """Test getting executions when none exist."""
        flow_id = uuid.uuid4()

        service.flow_execution_service.get_executions_by_flow = AsyncMock(
            return_value=[]
        )

        result = await service.get_flow_executions_by_flow(flow_id)

        assert result["success"] is True
        assert len(result["executions"]) == 0

    @pytest.mark.asyncio
    async def test_get_flow_executions_error(self, service):
        """Test error handling."""
        flow_id = uuid.uuid4()

        service.flow_execution_service.get_executions_by_flow = AsyncMock(
            side_effect=Exception("Database error")
        )

        result = await service.get_flow_executions_by_flow(flow_id)

        assert result["success"] is False
        assert "Database error" in result["error"]
