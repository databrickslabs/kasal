"""HITL router: multi-step approval and webhook workflows across several endpoints."""

from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock

import pytest

from src.api.hitl_router import (
    approve_gate,
    create_webhook,
    delete_webhook,
    get_execution_hitl_status,
    get_pending_approvals,
    get_webhook,
    reject_gate,
    update_webhook,
)
from src.schemas.hitl import (
    ExecutionHITLStatus,
    HITLActionResponse,
    HITLApprovalListResponse,
    HITLApprovalResponse,
    HITLApprovalStatusEnum,
    HITLApproveRequest,
    HITLRejectionActionEnum,
    HITLRejectRequest,
    HITLWebhookCreate,
    HITLWebhookEventEnum,
    HITLWebhookResponse,
    HITLWebhookUpdate,
)
from src.utils.user_context import GroupContext


class TestEndpointIntegration:
    """Integration-style tests for HITL router endpoints."""

    @pytest.mark.asyncio
    async def test_full_approval_workflow(
        self,
        mock_hitl_service: AsyncMock,
        mock_group_context: GroupContext,
    ):
        """Test the complete approval workflow."""
        # Step 1: Get pending approvals
        mock_hitl_service.get_pending_approvals.return_value = HITLApprovalListResponse(
            items=[
                HITLApprovalResponse(
                    id=1,
                    execution_id="exec-123",
                    flow_id="flow-456",
                    gate_node_id="gate-1",
                    crew_sequence=1,
                    status=HITLApprovalStatusEnum.PENDING,
                    gate_config={"message": "Review"},
                    created_at=datetime.now(timezone.utc),
                    group_id="test-group-123",
                    is_expired=False,
                )
            ],
            total=1,
            limit=50,
            offset=0,
        )

        pending = await get_pending_approvals(
            service=mock_hitl_service,
            group_context=mock_group_context,
            limit=50,
            offset=0,
        )
        assert pending.total == 1

        # Step 2: Approve the gate
        mock_hitl_service.approve.return_value = HITLActionResponse(
            success=True,
            approval_id=1,
            status=HITLApprovalStatusEnum.APPROVED,
            message="Gate approved successfully",
            execution_resumed=True,
        )

        result = await approve_gate(
            approval_id=1,
            request=HITLApproveRequest(comment="Approved"),
            service=mock_hitl_service,
            relauncher=MagicMock(),
            group_context=mock_group_context,
        )
        assert result.success is True
        assert result.execution_resumed is True

        # Step 3: Verify execution status
        mock_hitl_service.get_execution_hitl_status.return_value = ExecutionHITLStatus(
            execution_id="exec-123",
            has_pending_approval=False,
            pending_approval=None,
            approval_history=[],
            total_gates_passed=1,
        )

        status = await get_execution_hitl_status(
            execution_id="exec-123",
            service=mock_hitl_service,
            group_context=mock_group_context,
        )
        assert status.has_pending_approval is False
        assert status.total_gates_passed == 1

    @pytest.mark.asyncio
    async def test_full_rejection_workflow(
        self,
        mock_hitl_service: AsyncMock,
        mock_group_context: GroupContext,
    ):
        """Test the complete rejection workflow."""
        # Step 1: Reject the gate
        mock_hitl_service.reject.return_value = HITLActionResponse(
            success=True,
            approval_id=1,
            status=HITLApprovalStatusEnum.REJECTED,
            message="Gate rejected - flow execution failed",
            execution_resumed=False,
        )

        result = await reject_gate(
            approval_id=1,
            request=HITLRejectRequest(
                reason="Quality not acceptable",
                action=HITLRejectionActionEnum.REJECT,
            ),
            service=mock_hitl_service,
            relauncher=MagicMock(),
            group_context=mock_group_context,
        )

        assert result.success is True
        assert result.status == HITLApprovalStatusEnum.REJECTED
        assert result.execution_resumed is False

    @pytest.mark.asyncio
    async def test_webhook_crud_workflow(
        self,
        mock_webhook_service: AsyncMock,
        mock_group_context: GroupContext,
    ):
        """Test complete webhook CRUD operations."""
        now = datetime.now(timezone.utc)

        # Create
        mock_webhook_service.create_webhook.return_value = HITLWebhookResponse(
            id=1,
            group_id="test-group-123",
            name="Slack Notification",
            url="https://example.com/slack",
            enabled=True,
            events=[HITLWebhookEventEnum.GATE_REACHED],
            headers={},
            created_at=now,
            updated_at=None,
        )

        created = await create_webhook(
            webhook_data=HITLWebhookCreate(
                name="Slack Notification",
                url="https://example.com/slack",
            ),
            service=mock_webhook_service,
            group_context=mock_group_context,
        )
        assert created.id == 1

        # Read
        mock_webhook_service.get_webhook.return_value = created

        fetched = await get_webhook(
            webhook_id=1,
            service=mock_webhook_service,
            group_context=mock_group_context,
        )
        assert fetched.name == "Slack Notification"

        # Update
        updated_response = created.model_copy()
        updated_response.name = "Updated Name"
        mock_webhook_service.update_webhook.return_value = updated_response

        updated = await update_webhook(
            webhook_id=1,
            webhook_data=HITLWebhookUpdate(name="Updated Name"),
            service=mock_webhook_service,
            group_context=mock_group_context,
        )
        assert updated.name == "Updated Name"

        # Delete
        mock_webhook_service.delete_webhook.return_value = None

        await delete_webhook(
            webhook_id=1,
            service=mock_webhook_service,
            group_context=mock_group_context,
        )
        mock_webhook_service.delete_webhook.assert_called_once()
