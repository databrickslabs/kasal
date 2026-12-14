"""HITL execution-status endpoint tests (GET /hitl/execution/{execution_id}).

Split from test_hitl_router.py to keep that file under the size ratchet. Shared
fixtures live in conftest.py.
"""

from unittest.mock import AsyncMock

import pytest

from src.api.hitl_router import get_execution_hitl_status
from src.core.exceptions import KasalError
from src.schemas.hitl import ExecutionHITLStatus
from src.services.hitl.service import HITLServiceError
from src.utils.user_context import GroupContext


class TestGetExecutionHITLStatus:
    """Tests for get_execution_hitl_status endpoint."""

    @pytest.mark.asyncio
    async def test_get_execution_status_success(
        self,
        mock_hitl_service: AsyncMock,
        mock_group_context: GroupContext,
        sample_execution_hitl_status: ExecutionHITLStatus,
    ):
        """Test successful retrieval of execution HITL status."""
        mock_hitl_service.get_execution_hitl_status.return_value = (
            sample_execution_hitl_status
        )

        result = await get_execution_hitl_status(
            execution_id="exec-123",
            service=mock_hitl_service,
            group_context=mock_group_context,
            include_snapshot=True,
        )

        assert result.execution_id == "exec-123"
        assert result.has_pending_approval is True
        assert result.pending_approval is not None
        assert len(result.approval_history) == 1
        mock_hitl_service.get_execution_hitl_status.assert_called_once_with(
            execution_id="exec-123",
            group_id=mock_group_context.primary_group_id,
            include_snapshot=True,
        )

    @pytest.mark.asyncio
    async def test_get_execution_status_lean_poll_omits_snapshot(
        self,
        mock_hitl_service: AsyncMock,
        mock_group_context: GroupContext,
        sample_execution_hitl_status: ExecutionHITLStatus,
    ):
        """Pollers pass include_snapshot=False; the flag reaches the service unchanged."""
        mock_hitl_service.get_execution_hitl_status.return_value = (
            sample_execution_hitl_status
        )

        result = await get_execution_hitl_status(
            execution_id="exec-123",
            service=mock_hitl_service,
            group_context=mock_group_context,
            include_snapshot=False,
        )

        assert result.has_pending_approval is True
        mock_hitl_service.get_execution_hitl_status.assert_called_once_with(
            execution_id="exec-123",
            group_id=mock_group_context.primary_group_id,
            include_snapshot=False,
        )

    @pytest.mark.asyncio
    async def test_get_execution_status_no_pending(
        self,
        mock_hitl_service: AsyncMock,
        mock_group_context: GroupContext,
    ):
        """Test execution status when no pending approvals exist."""
        mock_hitl_service.get_execution_hitl_status.return_value = ExecutionHITLStatus(
            execution_id="exec-123",
            has_pending_approval=False,
            pending_approval=None,
            approval_history=[],
            total_gates_passed=2,
        )

        result = await get_execution_hitl_status(
            execution_id="exec-123",
            service=mock_hitl_service,
            group_context=mock_group_context,
        )

        assert result.has_pending_approval is False
        assert result.pending_approval is None
        assert result.total_gates_passed == 2

    @pytest.mark.asyncio
    async def test_get_execution_status_service_error(
        self,
        mock_hitl_service: AsyncMock,
        mock_group_context: GroupContext,
    ):
        """Test handling of service error (500)."""
        mock_hitl_service.get_execution_hitl_status.side_effect = HITLServiceError(
            "Failed to get HITL status"
        )

        with pytest.raises(KasalError) as exc_info:
            await get_execution_hitl_status(
                execution_id="exec-123",
                service=mock_hitl_service,
                group_context=mock_group_context,
            )

        assert exc_info.value.status_code == 500
        assert "Failed to get HITL status" in exc_info.value.detail
