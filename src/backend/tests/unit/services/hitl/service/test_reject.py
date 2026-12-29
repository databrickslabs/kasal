"""HITLService.reject, and the required-comment rule that guards both decisions."""

from unittest.mock import AsyncMock, patch

import pytest
from sqlalchemy.exc import SQLAlchemyError

from src.models.hitl_approval import HITLApprovalStatus
from src.schemas.hitl import (
    HITLActionResponse,
    HITLApprovalStatusEnum,
    HITLRejectionActionEnum,
)
from src.services.execution.hitl_relaunch import HITLRelauncher
from src.services.hitl.service import (
    HITLApprovalAlreadyProcessedError,
    HITLApprovalExpiredError,
    HITLApprovalNotFoundError,
    HITLPermissionDeniedError,
    HITLServiceError,
)


class TestReject:
    """Test cases for reject method."""

    @pytest.mark.asyncio
    async def test_reject_success_default_action(
        self, hitl_service, mock_approval_repository, mock_approval
    ):
        """Test successful rejection with default REJECT action."""
        mock_approval_repository.get_by_id.return_value = mock_approval
        mock_approval_repository.update_status.return_value = True

        with patch.object(hitl_service, "_fail_execution", new_callable=AsyncMock):
            result = await hitl_service.reject(
                relauncher=HITLRelauncher(hitl_service.session),
                approval_id=1,
                rejected_by="reviewer@example.com",
                group_id="group-123",
                reason="Output quality not acceptable",
            )

            assert isinstance(result, HITLActionResponse)
            assert result.success is True
            assert result.status == HITLApprovalStatusEnum.REJECTED
            assert result.execution_resumed is False
            assert "rejected" in result.message.lower()

    @pytest.mark.asyncio
    async def test_reject_with_retry_action(
        self, hitl_service, mock_approval_repository, mock_approval
    ):
        """Test rejection with RETRY action."""
        mock_approval_repository.get_by_id.return_value = mock_approval
        mock_approval_repository.update_status.return_value = True

        with patch.object(
            HITLRelauncher,
            "retry_previous_crew",
            new_callable=AsyncMock,
            return_value=True,
        ):
            result = await hitl_service.reject(
                relauncher=HITLRelauncher(hitl_service.session),
                approval_id=1,
                rejected_by="reviewer@example.com",
                group_id="group-123",
                reason="Please try again with different inputs",
                action=HITLRejectionActionEnum.RETRY,
            )

            assert result.success is True
            assert result.status == HITLApprovalStatusEnum.RETRY
            assert result.execution_resumed is True
            assert "retry" in result.message.lower()

            mock_approval_repository.update_status.assert_called_once_with(
                approval_id=1,
                status=HITLApprovalStatus.RETRY,
                responded_by="reviewer@example.com",
                rejection_reason="Please try again with different inputs",
                rejection_action=HITLRejectionActionEnum.RETRY.value,
            )

    @pytest.mark.asyncio
    async def test_reject_not_found(self, hitl_service, mock_approval_repository):
        """Test rejection when approval not found."""
        mock_approval_repository.get_by_id.return_value = None

        with pytest.raises(HITLApprovalNotFoundError):
            await hitl_service.reject(
                relauncher=HITLRelauncher(hitl_service.session),
                approval_id=999,
                rejected_by="reviewer@example.com",
                group_id="group-123",
                reason="Rejected",
            )

    @pytest.mark.asyncio
    async def test_reject_already_processed(
        self, hitl_service, mock_approval_repository, mock_processed_approval
    ):
        """Test rejection when already processed."""
        mock_approval_repository.get_by_id.return_value = mock_processed_approval

        with pytest.raises(HITLApprovalAlreadyProcessedError):
            await hitl_service.reject(
                relauncher=HITLRelauncher(hitl_service.session),
                approval_id=1,
                rejected_by="reviewer@example.com",
                group_id="group-123",
                reason="Rejected",
            )

    @pytest.mark.asyncio
    async def test_reject_expired(
        self, hitl_service, mock_approval_repository, mock_expired_approval
    ):
        """Test rejection when expired."""
        mock_approval_repository.get_by_id.return_value = mock_expired_approval

        with pytest.raises(HITLApprovalExpiredError):
            await hitl_service.reject(
                relauncher=HITLRelauncher(hitl_service.session),
                approval_id=1,
                rejected_by="reviewer@example.com",
                group_id="group-123",
                reason="Rejected",
            )

    @pytest.mark.asyncio
    async def test_reject_permission_denied(
        self,
        hitl_service,
        mock_approval_repository,
        mock_approval_with_allowed_approvers,
    ):
        """Test rejection when user not authorized."""
        mock_approval_repository.get_by_id.return_value = (
            mock_approval_with_allowed_approvers
        )

        with pytest.raises(HITLPermissionDeniedError):
            await hitl_service.reject(
                relauncher=HITLRelauncher(hitl_service.session),
                approval_id=1,
                rejected_by="unauthorized@example.com",
                group_id="group-123",
                reason="Rejected",
            )

    @pytest.mark.asyncio
    async def test_reject_database_error(
        self, hitl_service, mock_approval_repository, mock_approval
    ):
        """Test rejection handles database errors."""
        mock_approval_repository.get_by_id.return_value = mock_approval
        mock_approval_repository.update_status.side_effect = SQLAlchemyError(
            "Database error"
        )

        with pytest.raises(HITLServiceError) as exc_info:
            await hitl_service.reject(
                relauncher=HITLRelauncher(hitl_service.session),
                approval_id=1,
                rejected_by="reviewer@example.com",
                group_id="group-123",
                reason="Rejected",
            )

        assert "Failed to reject" in str(exc_info.value)


@pytest.mark.asyncio
@pytest.mark.parametrize("comment", [None, "", "   "])
async def test_required_comment_rejected_before_deciding(
    hitl_service, mock_approval, comment
):
    from src.services.hitl.service import HITLApprovalValidationError

    mock_approval.gate_config["require_comment"] = True
    hitl_service.approval_repo.get_by_id.return_value = mock_approval
    with pytest.raises(HITLApprovalValidationError, match="comment is required"):
        await hitl_service.approve(
            mock_approval.id,
            "reviewer@example.com",
            "group-1",
            comment=comment,
            relauncher=HITLRelauncher(hitl_service.session),
        )
    hitl_service.approval_repo.update_status.assert_not_awaited()
