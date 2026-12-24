"""HITL router: the approve and reject endpoints (split from test_hitl_router.py).

Covers the decision endpoints, including the relauncher they hand to the HITL
service, the OBO token, and the error mapping for each decision.
"""

from unittest.mock import ANY, AsyncMock, MagicMock

import pytest

from src.api.hitl_router import approve_gate, reject_gate
from src.core.exceptions import (
    ConflictError,
    ForbiddenError,
    GoneError,
    KasalError,
    NotFoundError,
)
from src.schemas.hitl import (
    HITLActionResponse,
    HITLApprovalStatusEnum,
    HITLApproveRequest,
    HITLRejectionActionEnum,
    HITLRejectRequest,
)
from src.services.hitl.service import (
    HITLApprovalAlreadyProcessedError,
    HITLApprovalExpiredError,
    HITLApprovalNotFoundError,
    HITLPermissionDeniedError,
    HITLServiceError,
)
from src.utils.user_context import GroupContext


@pytest.fixture
def mock_group_context_no_token() -> GroupContext:
    """Group context with no access token (no OBO)."""
    return GroupContext(
        group_ids=["test-group-123"],
        group_email="test@example.com",
        access_token=None,
    )


@pytest.fixture
def sample_action_response_approved() -> HITLActionResponse:
    """Create a sample action response for approval."""
    return HITLActionResponse(
        success=True,
        approval_id=1,
        status=HITLApprovalStatusEnum.APPROVED,
        message="Gate approved successfully",
        execution_resumed=True,
    )


@pytest.fixture
def sample_action_response_rejected() -> HITLActionResponse:
    """Create a sample action response for rejection."""
    return HITLActionResponse(
        success=True,
        approval_id=1,
        status=HITLApprovalStatusEnum.REJECTED,
        message="Gate rejected - flow execution failed",
        execution_resumed=False,
    )


class TestApproveGate:
    """Tests for approve_gate endpoint."""

    @pytest.mark.asyncio
    async def test_approve_gate_success(
        self,
        mock_hitl_service: AsyncMock,
        mock_group_context: GroupContext,
        sample_action_response_approved: HITLActionResponse,
    ):
        """Test successful approval of a gate."""
        mock_hitl_service.approve.return_value = sample_action_response_approved
        request = HITLApproveRequest(comment="Looks good!")

        result = await approve_gate(
            approval_id=1,
            request=request,
            service=mock_hitl_service,
            relauncher=MagicMock(),
            group_context=mock_group_context,
        )

        assert result.success is True
        assert result.status == HITLApprovalStatusEnum.APPROVED
        assert result.execution_resumed is True
        mock_hitl_service.approve.assert_called_once_with(
            approval_id=1,
            approved_by=mock_group_context.group_email,
            group_id=mock_group_context.primary_group_id,
            comment="Looks good!",
            user_token=mock_group_context.access_token,
            relauncher=ANY,
        )

    @pytest.mark.asyncio
    async def test_approve_gate_passes_user_token(
        self,
        mock_hitl_service: AsyncMock,
        mock_group_context: GroupContext,
        sample_action_response_approved: HITLActionResponse,
    ):
        """Test that user token is passed for OBO authentication."""
        mock_hitl_service.approve.return_value = sample_action_response_approved
        request = HITLApproveRequest(comment=None)

        await approve_gate(
            approval_id=1,
            request=request,
            service=mock_hitl_service,
            relauncher=MagicMock(),
            group_context=mock_group_context,
        )

        # Verify the user token was passed
        call_kwargs = mock_hitl_service.approve.call_args[1]
        assert call_kwargs["user_token"] == "test-obo-token-123"

    @pytest.mark.asyncio
    async def test_approve_gate_without_token(
        self,
        mock_hitl_service: AsyncMock,
        mock_group_context_no_token: GroupContext,
        sample_action_response_approved: HITLActionResponse,
    ):
        """Test approval when no access token is available."""
        mock_hitl_service.approve.return_value = sample_action_response_approved
        request = HITLApproveRequest(comment=None)

        result = await approve_gate(
            approval_id=1,
            request=request,
            service=mock_hitl_service,
            relauncher=MagicMock(),
            group_context=mock_group_context_no_token,
        )

        assert result.success is True
        call_kwargs = mock_hitl_service.approve.call_args[1]
        assert call_kwargs["user_token"] is None

    @pytest.mark.asyncio
    async def test_approve_gate_without_comment(
        self,
        mock_hitl_service: AsyncMock,
        mock_group_context: GroupContext,
        sample_action_response_approved: HITLActionResponse,
    ):
        """Test approval without a comment."""
        mock_hitl_service.approve.return_value = sample_action_response_approved
        request = HITLApproveRequest(comment=None)

        result = await approve_gate(
            approval_id=1,
            request=request,
            service=mock_hitl_service,
            relauncher=MagicMock(),
            group_context=mock_group_context,
        )

        assert result.success is True
        mock_hitl_service.approve.assert_called_once_with(
            approval_id=1,
            approved_by=mock_group_context.group_email,
            group_id=mock_group_context.primary_group_id,
            comment=None,
            user_token=mock_group_context.access_token,
            relauncher=ANY,
        )

    @pytest.mark.asyncio
    async def test_approve_gate_not_found(
        self,
        mock_hitl_service: AsyncMock,
        mock_group_context: GroupContext,
    ):
        """Test approval of non-existent gate (404)."""
        mock_hitl_service.approve.side_effect = HITLApprovalNotFoundError(
            "Approval 999 not found"
        )
        request = HITLApproveRequest(comment=None)

        with pytest.raises(NotFoundError) as exc_info:
            await approve_gate(
                approval_id=999,
                request=request,
                service=mock_hitl_service,
                relauncher=MagicMock(),
                group_context=mock_group_context,
            )

        assert exc_info.value.status_code == 404
        assert "Approval 999 not found" in exc_info.value.detail

    @pytest.mark.asyncio
    async def test_approve_gate_already_processed(
        self,
        mock_hitl_service: AsyncMock,
        mock_group_context: GroupContext,
    ):
        """Test approval of already processed gate (409)."""
        mock_hitl_service.approve.side_effect = HITLApprovalAlreadyProcessedError(
            "Approval 1 already processed with status: approved"
        )
        request = HITLApproveRequest(comment=None)

        with pytest.raises(ConflictError) as exc_info:
            await approve_gate(
                approval_id=1,
                request=request,
                service=mock_hitl_service,
                relauncher=MagicMock(),
                group_context=mock_group_context,
            )

        assert exc_info.value.status_code == 409
        assert "already processed" in exc_info.value.detail

    @pytest.mark.asyncio
    async def test_approve_gate_expired(
        self,
        mock_hitl_service: AsyncMock,
        mock_group_context: GroupContext,
    ):
        """Test approval of expired gate (410)."""
        mock_hitl_service.approve.side_effect = HITLApprovalExpiredError(
            "Approval 1 has expired"
        )
        request = HITLApproveRequest(comment=None)

        with pytest.raises(GoneError) as exc_info:
            await approve_gate(
                approval_id=1,
                request=request,
                service=mock_hitl_service,
                relauncher=MagicMock(),
                group_context=mock_group_context,
            )

        assert exc_info.value.status_code == 410
        assert "expired" in exc_info.value.detail

    @pytest.mark.asyncio
    async def test_approve_gate_permission_denied(
        self,
        mock_hitl_service: AsyncMock,
        mock_group_context: GroupContext,
    ):
        """Test approval when user lacks permission (403)."""
        mock_hitl_service.approve.side_effect = HITLPermissionDeniedError(
            "User test@example.com is not allowed to approve this gate"
        )
        request = HITLApproveRequest(comment=None)

        with pytest.raises(ForbiddenError) as exc_info:
            await approve_gate(
                approval_id=1,
                request=request,
                service=mock_hitl_service,
                relauncher=MagicMock(),
                group_context=mock_group_context,
            )

        assert exc_info.value.status_code == 403
        assert "not allowed to approve" in exc_info.value.detail

    @pytest.mark.asyncio
    async def test_approve_gate_service_error(
        self,
        mock_hitl_service: AsyncMock,
        mock_group_context: GroupContext,
    ):
        """Test handling of service error (500)."""
        mock_hitl_service.approve.side_effect = HITLServiceError(
            "Failed to resume execution"
        )
        request = HITLApproveRequest(comment=None)

        with pytest.raises(KasalError) as exc_info:
            await approve_gate(
                approval_id=1,
                request=request,
                service=mock_hitl_service,
                relauncher=MagicMock(),
                group_context=mock_group_context,
            )

        assert exc_info.value.status_code == 500
        assert "Failed to resume execution" in exc_info.value.detail

    @pytest.mark.asyncio
    async def test_approve_gate_unknown_email_fallback(
        self,
        mock_hitl_service: AsyncMock,
        sample_action_response_approved: HITLActionResponse,
    ):
        """Test that 'unknown' is used when group_email is None."""
        mock_hitl_service.approve.return_value = sample_action_response_approved
        request = HITLApproveRequest(comment=None)

        # Create context with None email
        context = GroupContext(
            group_ids=["test-group"], group_email=None, access_token="token"
        )

        await approve_gate(
            approval_id=1,
            request=request,
            service=mock_hitl_service,
            relauncher=MagicMock(),
            group_context=context,
        )

        call_kwargs = mock_hitl_service.approve.call_args[1]
        assert call_kwargs["approved_by"] == "unknown"


# =============================================================================
# POST /approvals/{approval_id}/reject Tests
# =============================================================================


class TestRejectGate:
    """Tests for reject_gate endpoint."""

    @pytest.mark.asyncio
    async def test_reject_gate_success(
        self,
        mock_hitl_service: AsyncMock,
        mock_group_context: GroupContext,
        sample_action_response_rejected: HITLActionResponse,
    ):
        """Test successful rejection of a gate."""
        mock_hitl_service.reject.return_value = sample_action_response_rejected
        request = HITLRejectRequest(reason="Output quality is poor")  # REJECT

        result = await reject_gate(
            approval_id=1,
            request=request,
            service=mock_hitl_service,
            relauncher=MagicMock(),
            group_context=mock_group_context,
        )

        assert result.success is True
        assert result.status == HITLApprovalStatusEnum.REJECTED
        assert result.execution_resumed is False
        mock_hitl_service.reject.assert_called_once_with(
            approval_id=1,
            rejected_by=mock_group_context.group_email,
            group_id=mock_group_context.primary_group_id,
            reason="Output quality is poor",
            action=HITLRejectionActionEnum.REJECT,
            user_token=mock_group_context.access_token,
            relauncher=ANY,
        )

    @pytest.mark.asyncio
    async def test_reject_gate_with_retry_action(
        self,
        mock_hitl_service: AsyncMock,
        mock_group_context: GroupContext,
    ):
        """Test rejection with retry action."""
        mock_hitl_service.reject.return_value = HITLActionResponse(
            success=True,
            approval_id=1,
            status=HITLApprovalStatusEnum.RETRY,
            message="Gate rejected - retrying previous crew",
            execution_resumed=True,
        )
        request = HITLRejectRequest(
            reason="Needs improvement",
            action=HITLRejectionActionEnum.RETRY,
        )

        result = await reject_gate(
            approval_id=1,
            request=request,
            service=mock_hitl_service,
            relauncher=MagicMock(),
            group_context=mock_group_context,
        )

        assert result.success is True
        assert result.status == HITLApprovalStatusEnum.RETRY
        assert result.execution_resumed is True
        mock_hitl_service.reject.assert_called_once_with(
            approval_id=1,
            rejected_by=mock_group_context.group_email,
            group_id=mock_group_context.primary_group_id,
            reason="Needs improvement",
            action=HITLRejectionActionEnum.RETRY,
            user_token=mock_group_context.access_token,
            relauncher=ANY,
        )

    @pytest.mark.asyncio
    async def test_reject_gate_not_found(
        self,
        mock_hitl_service: AsyncMock,
        mock_group_context: GroupContext,
    ):
        """Test rejection of non-existent gate (404)."""
        mock_hitl_service.reject.side_effect = HITLApprovalNotFoundError(
            "Approval 999 not found"
        )
        request = HITLRejectRequest(reason="Test reason")

        with pytest.raises(NotFoundError) as exc_info:
            await reject_gate(
                approval_id=999,
                request=request,
                service=mock_hitl_service,
                relauncher=MagicMock(),
                group_context=mock_group_context,
            )

        assert exc_info.value.status_code == 404
        assert "Approval 999 not found" in exc_info.value.detail

    @pytest.mark.asyncio
    async def test_reject_gate_already_processed(
        self,
        mock_hitl_service: AsyncMock,
        mock_group_context: GroupContext,
    ):
        """Test rejection of already processed gate (409)."""
        mock_hitl_service.reject.side_effect = HITLApprovalAlreadyProcessedError(
            "Approval 1 already processed"
        )
        request = HITLRejectRequest(reason="Test reason")

        with pytest.raises(ConflictError) as exc_info:
            await reject_gate(
                approval_id=1,
                request=request,
                service=mock_hitl_service,
                relauncher=MagicMock(),
                group_context=mock_group_context,
            )

        assert exc_info.value.status_code == 409
        assert "already processed" in exc_info.value.detail

    @pytest.mark.asyncio
    async def test_reject_gate_expired(
        self,
        mock_hitl_service: AsyncMock,
        mock_group_context: GroupContext,
    ):
        """Test rejection of expired gate (410)."""
        mock_hitl_service.reject.side_effect = HITLApprovalExpiredError(
            "Approval 1 has expired"
        )
        request = HITLRejectRequest(reason="Test reason")

        with pytest.raises(GoneError) as exc_info:
            await reject_gate(
                approval_id=1,
                request=request,
                service=mock_hitl_service,
                relauncher=MagicMock(),
                group_context=mock_group_context,
            )

        assert exc_info.value.status_code == 410
        assert "expired" in exc_info.value.detail

    @pytest.mark.asyncio
    async def test_reject_gate_permission_denied(
        self,
        mock_hitl_service: AsyncMock,
        mock_group_context: GroupContext,
    ):
        """Test rejection when user lacks permission (403)."""
        mock_hitl_service.reject.side_effect = HITLPermissionDeniedError(
            "User test@example.com is not allowed to reject this gate"
        )
        request = HITLRejectRequest(reason="Test reason")

        with pytest.raises(ForbiddenError) as exc_info:
            await reject_gate(
                approval_id=1,
                request=request,
                service=mock_hitl_service,
                relauncher=MagicMock(),
                group_context=mock_group_context,
            )

        assert exc_info.value.status_code == 403
        assert "not allowed to reject" in exc_info.value.detail

    @pytest.mark.asyncio
    async def test_reject_gate_service_error(
        self,
        mock_hitl_service: AsyncMock,
        mock_group_context: GroupContext,
    ):
        """Test handling of service error (500)."""
        mock_hitl_service.reject.side_effect = HITLServiceError(
            "Failed to fail execution"
        )
        request = HITLRejectRequest(reason="Test reason")

        with pytest.raises(KasalError) as exc_info:
            await reject_gate(
                approval_id=1,
                request=request,
                service=mock_hitl_service,
                relauncher=MagicMock(),
                group_context=mock_group_context,
            )

        assert exc_info.value.status_code == 500
        assert "Failed to fail execution" in exc_info.value.detail


# =============================================================================
# Webhook Endpoint Tests
# =============================================================================
