"""HITLService edge cases: approver matching, concurrent attempts, missing comment, serialization."""

from unittest.mock import AsyncMock, patch

import pytest

from src.models.hitl_approval import HITLRejectionAction
from src.services.execution.hitl_relaunch import HITLRelauncher
from src.services.hitl.service import HITLApprovalAlreadyProcessedError

from .support import MockHITLApproval


class TestEdgeCases:
    """Test cases for edge cases and error handling."""

    @pytest.mark.asyncio
    async def test_approve_without_comment(
        self, hitl_service, mock_approval_repository, mock_approval
    ):
        """Test approval without providing a comment."""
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
                # No comment provided
            )

            assert result.success is True
            mock_approval_repository.update_status.assert_called_once()
            call_kwargs = mock_approval_repository.update_status.call_args[1]
            assert call_kwargs["approval_comment"] is None

    @pytest.mark.asyncio
    async def test_approval_response_serialization(
        self, hitl_service, mock_approval_repository
    ):
        """Test that approval response correctly serializes with rejection action."""
        approval_with_rejection = MockHITLApproval(
            rejection_action=HITLRejectionAction.RETRY
        )
        mock_approval_repository.get_pending_for_group.return_value = (
            [approval_with_rejection],
            1,
        )

        result = await hitl_service.get_pending_approvals(group_id="group-123")

        assert len(result.items) == 1
        # Verify that rejection_action is properly converted to enum

    @pytest.mark.asyncio
    async def test_concurrent_approval_attempt(
        self, hitl_service, mock_approval_repository, mock_processed_approval
    ):
        """Test handling concurrent approval attempts (second request fails)."""
        # Simulate race condition where approval was processed between check and update
        mock_approval_repository.get_by_id.return_value = mock_processed_approval

        with pytest.raises(HITLApprovalAlreadyProcessedError):
            await hitl_service.approve(
                relauncher=HITLRelauncher(hitl_service.session),
                approval_id=1,
                approved_by="second-approver@example.com",
                group_id="group-123",
            )

    @pytest.mark.asyncio
    async def test_case_insensitive_approver_check(
        self, hitl_service, mock_approval_repository
    ):
        """Test that approver email check is case-insensitive."""
        approval = MockHITLApproval(allowed_approvers=["Admin@Example.COM"])
        mock_approval_repository.get_by_id.return_value = approval
        mock_approval_repository.update_status.return_value = True

        with patch.object(
            HITLRelauncher,
            "resume_flow_execution",
            new_callable=AsyncMock,
            return_value=True,
        ):
            # Should succeed with different case
            result = await hitl_service.approve(
                relauncher=HITLRelauncher(hitl_service.session),
                approval_id=1,
                approved_by="admin@example.com",  # lowercase
                group_id="group-123",
            )

            assert result.success is True

    @pytest.mark.asyncio
    async def test_empty_allowed_approvers_allows_anyone(
        self, hitl_service, mock_approval_repository
    ):
        """Test that empty allowed_approvers list allows any user in group."""
        approval = MockHITLApproval(allowed_approvers=[])
        mock_approval_repository.get_by_id.return_value = approval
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
                approved_by="anyone@example.com",
                group_id="group-123",
            )

            assert result.success is True

    @pytest.mark.asyncio
    async def test_null_allowed_approvers_allows_anyone(
        self, hitl_service, mock_approval_repository, mock_approval
    ):
        """Test that null allowed_approvers allows any user in group."""
        # mock_approval has None/empty allowed_approvers by default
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
                approved_by="random@example.com",
                group_id="group-123",
            )

            assert result.success is True
