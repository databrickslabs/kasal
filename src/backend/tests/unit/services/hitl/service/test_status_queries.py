"""Pending-approval listing, per-execution HITL status and approval lookup."""

from unittest.mock import AsyncMock

import pytest
from sqlalchemy.exc import SQLAlchemyError

from src.models.hitl_approval import HITLApprovalStatus
from src.schemas.hitl import ExecutionHITLStatus, HITLApprovalListResponse
from src.services.hitl.service import HITLServiceError

from .support import MockHITLApproval


class TestGetPendingApprovals:
    """Test cases for get_pending_approvals method."""

    @pytest.mark.asyncio
    async def test_get_pending_approvals_success(
        self, hitl_service, mock_approval_repository
    ):
        """Test successful retrieval of pending approvals."""
        approvals = [
            MockHITLApproval(id=1, gate_node_id="gate-1"),
            MockHITLApproval(id=2, gate_node_id="gate-2"),
        ]
        mock_approval_repository.get_pending_for_group.return_value = (approvals, 2)

        result = await hitl_service.get_pending_approvals(
            group_id="group-123", limit=50, offset=0
        )

        assert isinstance(result, HITLApprovalListResponse)
        assert result.total == 2
        assert len(result.items) == 2
        assert result.limit == 50
        assert result.offset == 0
        # The list response also omits the heavy output (lazy-loaded on demand)
        # but flags that it exists.
        assert all(item.previous_crew_output is None for item in result.items)
        assert all(item.has_previous_crew_output for item in result.items)

        mock_approval_repository.get_pending_for_group.assert_called_once_with(
            group_id="group-123", limit=50, offset=0
        )

    @pytest.mark.asyncio
    async def test_get_pending_approvals_empty(
        self, hitl_service, mock_approval_repository
    ):
        """Test getting pending approvals when none exist."""
        mock_approval_repository.get_pending_for_group.return_value = ([], 0)

        result = await hitl_service.get_pending_approvals(group_id="group-123")

        assert result.total == 0
        assert len(result.items) == 0

    @pytest.mark.asyncio
    async def test_get_pending_approvals_with_pagination(
        self, hitl_service, mock_approval_repository
    ):
        """Test pagination of pending approvals."""
        approvals = [MockHITLApproval(id=3)]
        mock_approval_repository.get_pending_for_group.return_value = (approvals, 5)

        result = await hitl_service.get_pending_approvals(
            group_id="group-123", limit=2, offset=4
        )

        assert result.total == 5
        assert len(result.items) == 1
        assert result.limit == 2
        assert result.offset == 4

    @pytest.mark.asyncio
    async def test_get_pending_approvals_database_error(
        self, hitl_service, mock_approval_repository
    ):
        """Test handling of database errors."""
        mock_approval_repository.get_pending_for_group.side_effect = SQLAlchemyError(
            "Database error"
        )

        with pytest.raises(HITLServiceError) as exc_info:
            await hitl_service.get_pending_approvals(group_id="group-123")

        assert "Failed to get pending approvals" in str(exc_info.value)


class TestGetExecutionHITLStatus:
    """Test cases for get_execution_hitl_status method."""

    @pytest.mark.asyncio
    async def test_get_execution_hitl_status_with_pending(
        self, hitl_service, mock_approval_repository
    ):
        """Test getting HITL status with pending approval."""
        approvals = [
            MockHITLApproval(id=1, status=HITLApprovalStatus.APPROVED),
            MockHITLApproval(id=2, status=HITLApprovalStatus.PENDING),
        ]
        mock_approval_repository.get_all_for_execution.return_value = approvals

        result = await hitl_service.get_execution_hitl_status(
            execution_id="exec-123", group_id="group-123"
        )

        assert isinstance(result, ExecutionHITLStatus)
        assert result.execution_id == "exec-123"
        assert result.has_pending_approval is True
        assert result.pending_approval is not None
        assert result.pending_approval.id == 2
        assert result.total_gates_passed == 1
        assert len(result.approval_history) == 2

    @pytest.mark.asyncio
    async def test_get_execution_hitl_status_omits_heavy_output(
        self, hitl_service, mock_approval_repository
    ):
        """The status response must OMIT previous_crew_output (it can be ~1 MB and
        made the config-gen gate slow to open) but flag that output exists + its
        size so the client lazy-loads it via GET /approvals/{id}."""
        big = "x" * 900_000
        approvals = [
            MockHITLApproval(
                id=2, status=HITLApprovalStatus.PENDING, previous_crew_output=big
            ),
        ]
        mock_approval_repository.get_all_for_execution.return_value = approvals

        result = await hitl_service.get_execution_hitl_status(
            execution_id="exec-123", group_id="group-123"
        )

        pa = result.pending_approval
        assert pa is not None
        assert pa.previous_crew_output is None  # omitted
        assert pa.has_previous_crew_output is True  # but flagged
        assert pa.previous_crew_output_size == len(big)  # with size

    @pytest.mark.asyncio
    async def test_get_execution_hitl_status_can_omit_flow_state_snapshot(
        self, hitl_service, mock_approval_repository
    ):
        """Pollers ask for include_snapshot=False; the snapshot is kept by default."""
        snapshot = {"orders": "x" * 1000}
        mock_approval_repository.get_all_for_execution.return_value = [
            MockHITLApproval(
                id=2, status=HITLApprovalStatus.PENDING, flow_state_snapshot=snapshot
            ),
        ]

        lean = await hitl_service.get_execution_hitl_status(
            execution_id="exec-123", group_id="group-123", include_snapshot=False
        )
        assert lean.pending_approval.flow_state_snapshot is None
        assert lean.approval_history[0].flow_state_snapshot is None
        assert lean.pending_approval.id == 2

        full = await hitl_service.get_execution_hitl_status(
            execution_id="exec-123", group_id="group-123"
        )
        assert full.pending_approval.flow_state_snapshot == snapshot

    @pytest.mark.asyncio
    async def test_get_execution_hitl_status_no_pending(
        self, hitl_service, mock_approval_repository
    ):
        """Test getting HITL status without pending approval."""
        approvals = [
            MockHITLApproval(id=1, status=HITLApprovalStatus.APPROVED),
            MockHITLApproval(id=2, status=HITLApprovalStatus.APPROVED),
        ]
        mock_approval_repository.get_all_for_execution.return_value = approvals

        result = await hitl_service.get_execution_hitl_status(
            execution_id="exec-123", group_id="group-123"
        )

        assert result.has_pending_approval is False
        assert result.pending_approval is None
        assert result.total_gates_passed == 2

    @pytest.mark.asyncio
    async def test_get_execution_hitl_status_no_history(
        self, hitl_service, mock_approval_repository
    ):
        """Test getting HITL status for execution with no approvals."""
        mock_approval_repository.get_all_for_execution.return_value = []

        result = await hitl_service.get_execution_hitl_status(
            execution_id="exec-123", group_id="group-123"
        )

        assert result.has_pending_approval is False
        assert result.pending_approval is None
        assert result.total_gates_passed == 0
        assert len(result.approval_history) == 0

    @pytest.mark.asyncio
    async def test_get_execution_hitl_status_database_error(
        self, hitl_service, mock_approval_repository
    ):
        """Test handling of database errors."""
        mock_approval_repository.get_all_for_execution.side_effect = SQLAlchemyError(
            "Database error"
        )

        with pytest.raises(HITLServiceError) as exc_info:
            await hitl_service.get_execution_hitl_status(
                execution_id="exec-123", group_id="group-123"
            )

        assert "Failed to get HITL status" in str(exc_info.value)


class TestGetApprovalCoercesId:
    """Cross-domain callers hold the approval id as ``str(approval.id)``; the
    column is an integer and asyncpg rejects a str bound to it."""

    @pytest.mark.asyncio
    async def test_string_id_is_queried_as_int(
        self, hitl_service, mock_approval_repository
    ):
        mock_approval_repository.get_by_id = AsyncMock(return_value=None)
        await hitl_service.get_approval("42")
        mock_approval_repository.get_by_id.assert_awaited_once_with(42)
