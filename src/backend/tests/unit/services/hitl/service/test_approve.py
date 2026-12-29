"""HITLService.approve: permission, expiry, already-processed and relaunch paths."""

from unittest.mock import AsyncMock, patch

import pytest
from sqlalchemy.exc import SQLAlchemyError

from src.models.hitl_approval import HITLApprovalStatus
from src.schemas.hitl import HITLActionResponse, HITLApprovalStatusEnum
from src.services.execution.hitl_relaunch import HITLRelauncher
from src.services.hitl.service import (
    HITLApprovalAlreadyProcessedError,
    HITLApprovalExpiredError,
    HITLApprovalNotFoundError,
    HITLPermissionDeniedError,
    HITLServiceError,
)


class TestApprove:
    """Test cases for approve method."""

    @pytest.mark.asyncio
    async def test_approve_success(
        self, hitl_service, mock_approval_repository, mock_approval
    ):
        """Test successful approval."""
        mock_approval_repository.get_by_id.return_value = mock_approval
        mock_approval_repository.update_status.return_value = True

        with patch.object(
            HITLRelauncher,
            "resume_flow_execution",
            new_callable=AsyncMock,
            return_value=True,
        ):
            result = await hitl_service.approve(
                relauncher=HITLRelauncher(hitl_service.session),
                approval_id=1,
                approved_by="approver@example.com",
                group_id="group-123",
                comment="Looks good",
            )

            assert isinstance(result, HITLActionResponse)
            assert result.success is True
            assert result.approval_id == 1
            assert result.status == HITLApprovalStatusEnum.APPROVED
            assert result.execution_resumed is True

            mock_approval_repository.update_status.assert_called_once_with(
                approval_id=1,
                status=HITLApprovalStatus.APPROVED,
                responded_by="approver@example.com",
                approval_comment="Looks good",
            )

    @pytest.mark.asyncio
    async def test_approve_with_user_token(
        self, hitl_service, mock_approval_repository, mock_approval
    ):
        """Test approval passes user token for OBO authentication."""
        mock_approval_repository.get_by_id.return_value = mock_approval
        mock_approval_repository.update_status.return_value = True

        with patch.object(
            HITLRelauncher,
            "resume_flow_execution",
            new_callable=AsyncMock,
            return_value=True,
        ) as mock_resume:
            await hitl_service.approve(
                relauncher=HITLRelauncher(hitl_service.session),
                approval_id=1,
                approved_by="approver@example.com",
                group_id="group-123",
                user_token="user-access-token-123",
            )

            mock_resume.assert_called_once()
            call_kwargs = mock_resume.call_args
            assert call_kwargs[1]["user_token"] == "user-access-token-123"

    @pytest.mark.asyncio
    async def test_approve_not_found(self, hitl_service, mock_approval_repository):
        """Test approval when approval record not found."""
        mock_approval_repository.get_by_id.return_value = None

        with pytest.raises(HITLApprovalNotFoundError) as exc_info:
            await hitl_service.approve(
                relauncher=HITLRelauncher(hitl_service.session),
                approval_id=999,
                approved_by="approver@example.com",
                group_id="group-123",
            )

        assert "Approval 999 not found" in str(exc_info.value)

    @pytest.mark.asyncio
    async def test_approve_already_processed(
        self, hitl_service, mock_approval_repository, mock_processed_approval
    ):
        """Test approval when already processed."""
        mock_approval_repository.get_by_id.return_value = mock_processed_approval

        with pytest.raises(HITLApprovalAlreadyProcessedError) as exc_info:
            await hitl_service.approve(
                relauncher=HITLRelauncher(hitl_service.session),
                approval_id=1,
                approved_by="approver@example.com",
                group_id="group-123",
            )

        assert "already processed" in str(exc_info.value)

    @pytest.mark.asyncio
    async def test_approve_expired(
        self, hitl_service, mock_approval_repository, mock_expired_approval
    ):
        """Test approval when approval has expired."""
        mock_approval_repository.get_by_id.return_value = mock_expired_approval

        with pytest.raises(HITLApprovalExpiredError) as exc_info:
            await hitl_service.approve(
                relauncher=HITLRelauncher(hitl_service.session),
                approval_id=1,
                approved_by="approver@example.com",
                group_id="group-123",
            )

        assert "has expired" in str(exc_info.value)

    @pytest.mark.asyncio
    async def test_approve_permission_denied(
        self,
        hitl_service,
        mock_approval_repository,
        mock_approval_with_allowed_approvers,
    ):
        """Test approval when user not in allowed approvers list."""
        mock_approval_repository.get_by_id.return_value = (
            mock_approval_with_allowed_approvers
        )

        with pytest.raises(HITLPermissionDeniedError) as exc_info:
            await hitl_service.approve(
                relauncher=HITLRelauncher(hitl_service.session),
                approval_id=1,
                approved_by="unauthorized@example.com",
                group_id="group-123",
            )

        assert "not allowed to approve" in str(exc_info.value)

    @pytest.mark.asyncio
    async def test_approve_with_allowed_approver(
        self,
        hitl_service,
        mock_approval_repository,
        mock_approval_with_allowed_approvers,
    ):
        """Test approval by user in allowed approvers list."""
        mock_approval_repository.get_by_id.return_value = (
            mock_approval_with_allowed_approvers
        )
        mock_approval_repository.update_status.return_value = True

        with patch.object(
            HITLRelauncher,
            "resume_flow_execution",
            new_callable=AsyncMock,
            return_value=True,
        ):
            result = await hitl_service.approve(
                relauncher=HITLRelauncher(hitl_service.session),
                approval_id=1,
                approved_by="admin@example.com",  # In allowed list
                group_id="group-123",
            )

            assert result.success is True

    @pytest.mark.asyncio
    async def test_approve_database_error(
        self, hitl_service, mock_approval_repository, mock_approval
    ):
        """Test approval handles database errors."""
        mock_approval_repository.get_by_id.return_value = mock_approval
        mock_approval_repository.update_status.side_effect = SQLAlchemyError(
            "Database error"
        )

        with pytest.raises(HITLServiceError) as exc_info:
            await hitl_service.approve(
                relauncher=HITLRelauncher(hitl_service.session),
                approval_id=1,
                approved_by="approver@example.com",
                group_id="group-123",
            )

        assert "Failed to approve" in str(exc_info.value)
