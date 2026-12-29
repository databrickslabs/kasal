"""What follows a timeout or a decision: expiry, flow resume, crew retry, failing and updating the run."""

from unittest.mock import AsyncMock, patch

import pytest
from sqlalchemy.exc import SQLAlchemyError

from src.models.execution_status import ExecutionStatus
from src.models.hitl_approval import HITLApprovalStatus, HITLTimeoutAction
from src.services.execution.hitl_relaunch import HITLRelauncher
from src.services.hitl.service import HITLServiceError

from .support import MockExecutionHistory, MockHITLApproval


class TestProcessExpiredApprovals:
    """Test cases for process_expired_approvals method."""

    @pytest.mark.asyncio
    async def test_process_expired_approvals_auto_reject(
        self, hitl_service, mock_approval_repository
    ):
        """Test processing expired approvals with auto_reject action."""
        expired_approval = MockHITLApproval(
            id=1, gate_config={"timeout_action": HITLTimeoutAction.AUTO_REJECT}
        )
        mock_approval_repository.get_expired_pending.return_value = [expired_approval]
        mock_approval_repository.update_status.return_value = True

        with patch.object(hitl_service, "_fail_execution", new_callable=AsyncMock):
            result = await hitl_service.process_expired_approvals()

            assert result == [1]
            mock_approval_repository.update_status.assert_called_once_with(
                approval_id=1,
                status=HITLApprovalStatus.TIMEOUT,
                responded_by="system",
                rejection_reason="Approval timed out (auto-rejected)",
            )

    @pytest.mark.asyncio
    async def test_process_expired_approvals_fail_action(
        self, hitl_service, mock_approval_repository
    ):
        """Test processing expired approvals with fail action."""
        expired_approval = MockHITLApproval(
            id=1, gate_config={"timeout_action": HITLTimeoutAction.FAIL}
        )
        mock_approval_repository.get_expired_pending.return_value = [expired_approval]
        mock_approval_repository.update_status.return_value = True

        with patch.object(hitl_service, "_fail_execution", new_callable=AsyncMock):
            result = await hitl_service.process_expired_approvals()

            assert result == [1]
            mock_approval_repository.update_status.assert_called_once_with(
                approval_id=1,
                status=HITLApprovalStatus.TIMEOUT,
                responded_by="system",
                rejection_reason="Approval timed out",
            )

    @pytest.mark.asyncio
    async def test_process_expired_approvals_multiple(
        self, hitl_service, mock_approval_repository
    ):
        """Test processing multiple expired approvals."""
        expired_approvals = [
            MockHITLApproval(id=1),
            MockHITLApproval(id=2),
            MockHITLApproval(id=3),
        ]
        mock_approval_repository.get_expired_pending.return_value = expired_approvals
        mock_approval_repository.update_status.return_value = True

        with patch.object(hitl_service, "_fail_execution", new_callable=AsyncMock):
            result = await hitl_service.process_expired_approvals()

            assert result == [1, 2, 3]
            assert mock_approval_repository.update_status.call_count == 3

    @pytest.mark.asyncio
    async def test_process_expired_approvals_none_expired(
        self, hitl_service, mock_approval_repository
    ):
        """Test processing when no approvals are expired."""
        mock_approval_repository.get_expired_pending.return_value = []

        result = await hitl_service.process_expired_approvals()

        assert result == []
        mock_approval_repository.update_status.assert_not_called()

    @pytest.mark.asyncio
    async def test_process_expired_approvals_partial_failure(
        self, hitl_service, mock_approval_repository
    ):
        """Test processing continues when individual approval processing fails."""
        expired_approvals = [
            MockHITLApproval(id=1),
            MockHITLApproval(id=2),
        ]
        mock_approval_repository.get_expired_pending.return_value = expired_approvals

        # First call succeeds, second fails
        mock_approval_repository.update_status.side_effect = [
            True,
            Exception("Update failed"),
        ]

        with patch.object(hitl_service, "_fail_execution", new_callable=AsyncMock):
            result = await hitl_service.process_expired_approvals()

            # Only first approval should be in results
            assert result == [1]

    @pytest.mark.asyncio
    async def test_process_expired_approvals_database_error(
        self, hitl_service, mock_approval_repository
    ):
        """Test handling of database error when fetching expired approvals."""
        mock_approval_repository.get_expired_pending.side_effect = SQLAlchemyError(
            "Database error"
        )

        with pytest.raises(HITLServiceError) as exc_info:
            await hitl_service.process_expired_approvals()

        assert "Failed to process expired approvals" in str(exc_info.value)


class TestResumeFlowExecution:
    """Test cases for _resume_flow_execution private method."""

    @pytest.mark.asyncio
    async def test_resume_flow_execution_success(
        self, hitl_service, mock_approval, mock_session
    ):
        """Test successful flow resume after approval."""
        mock_execution = MockExecutionHistory()

        with (
            patch(
                "src.repositories.execution_history_repository.ExecutionHistoryRepository"
            ) as mock_repo_class,
            patch("src.services.execution.kasal_service.KasalExecutionService"),
            patch("src.services.execution.status.ExecutionStatusService"),
            patch("src.utils.user_context.GroupContext"),
            patch("asyncio.create_task") as mock_create_task,
            patch.object(
                HITLRelauncher, "_update_execution_status", new_callable=AsyncMock
            ),
        ):

            mock_repo = AsyncMock()
            mock_repo.get_execution_by_job_id.return_value = mock_execution
            mock_repo_class.return_value = mock_repo

            result = await HITLRelauncher(hitl_service.session).resume_flow_execution(
                approval=mock_approval, user_token="user-token-123"
            )

            assert result is True
            mock_create_task.assert_called_once()

    @pytest.mark.asyncio
    async def test_resume_flow_execution_not_found(self, hitl_service, mock_approval):
        """Test resume when execution not found."""
        with (
            patch(
                "src.repositories.execution_history_repository.ExecutionHistoryRepository"
            ) as mock_repo_class,
            patch.object(
                HITLRelauncher, "_update_execution_status", new_callable=AsyncMock
            ),
        ):

            mock_repo = AsyncMock()
            mock_repo.get_execution_by_job_id.return_value = None
            mock_repo_class.return_value = mock_repo

            result = await HITLRelauncher(hitl_service.session).resume_flow_execution(
                approval=mock_approval
            )

            assert result is False

    @pytest.mark.asyncio
    async def test_resume_flow_execution_exception(self, hitl_service, mock_approval):
        """Test resume handles exceptions gracefully."""
        with patch(
            "src.repositories.execution_history_repository.ExecutionHistoryRepository"
        ) as mock_repo_class:
            mock_repo_class.side_effect = Exception("Unexpected error")

            result = await HITLRelauncher(hitl_service.session).resume_flow_execution(
                approval=mock_approval
            )

            assert result is False


class TestRetryPreviousCrew:
    """Test cases for _retry_previous_crew private method."""

    @pytest.mark.asyncio
    async def test_retry_previous_crew_success(self, hitl_service, mock_approval):
        """Test successful retry of previous crew."""
        mock_execution = MockExecutionHistory()

        with (
            patch(
                "src.repositories.execution_history_repository.ExecutionHistoryRepository"
            ) as mock_repo_class,
            patch("src.services.execution.kasal_service.KasalExecutionService"),
            patch("src.services.execution.status.ExecutionStatusService"),
            patch("src.utils.user_context.GroupContext"),
            patch("asyncio.create_task") as mock_create_task,
            patch.object(
                HITLRelauncher, "_update_execution_status", new_callable=AsyncMock
            ),
        ):

            mock_repo = AsyncMock()
            mock_repo.get_execution_by_job_id.return_value = mock_execution
            mock_repo_class.return_value = mock_repo

            result = await HITLRelauncher(hitl_service.session).retry_previous_crew(
                mock_approval
            )

            assert result is True
            mock_create_task.assert_called_once()

    @pytest.mark.asyncio
    async def test_retry_previous_crew_not_found(self, hitl_service, mock_approval):
        """Test retry when execution not found."""
        with (
            patch(
                "src.repositories.execution_history_repository.ExecutionHistoryRepository"
            ) as mock_repo_class,
            patch.object(
                HITLRelauncher, "_update_execution_status", new_callable=AsyncMock
            ),
        ):

            mock_repo = AsyncMock()
            mock_repo.get_execution_by_job_id.return_value = None
            mock_repo_class.return_value = mock_repo

            result = await HITLRelauncher(hitl_service.session).retry_previous_crew(
                mock_approval
            )

            assert result is False

    @pytest.mark.asyncio
    async def test_retry_previous_crew_exception(self, hitl_service, mock_approval):
        """Test retry handles exceptions gracefully."""
        with patch(
            "src.repositories.execution_history_repository.ExecutionHistoryRepository"
        ) as mock_repo_class:
            mock_repo_class.side_effect = Exception("Unexpected error")

            result = await HITLRelauncher(hitl_service.session).retry_previous_crew(
                mock_approval
            )

            assert result is False


class TestFailExecution:
    """Test cases for _fail_execution private method."""

    @pytest.mark.asyncio
    async def test_fail_execution_success(self, hitl_service, mock_approval):
        """Test successful execution failure."""
        with patch.object(
            hitl_service, "_update_execution_status", new_callable=AsyncMock
        ) as mock_update:
            await hitl_service._fail_execution(
                approval=mock_approval, reason="Output quality not acceptable"
            )

            mock_update.assert_called_once_with(
                execution_id=mock_approval.execution_id,
                status=ExecutionStatus.REJECTED.value,
                message="HITL gate rejected: Output quality not acceptable",
            )

    @pytest.mark.asyncio
    async def test_fail_execution_handles_error(self, hitl_service, mock_approval):
        """Test fail_execution handles errors gracefully."""
        with patch.object(
            hitl_service,
            "_update_execution_status",
            new_callable=AsyncMock,
            side_effect=Exception("Update failed"),
        ):
            # Should not raise, just log the error
            await hitl_service._fail_execution(
                approval=mock_approval, reason="Test reason"
            )


class TestUpdateExecutionStatus:
    """Test cases for _update_execution_status private method."""

    @pytest.mark.asyncio
    async def test_update_execution_status_delegates_to_the_owning_service(
        self, hitl_service, mock_session
    ):
        """Run status belongs to ExecutionStatusService, so HITL asks it.

        This used to patch ExecutionHistoryRepository and assert HITL mutated the
        row itself — which duplicated the transition rules the owning service
        applies (terminal-status handling, completed_at, the in-memory cache).
        """
        with patch(
            "src.services.execution.status.ExecutionStatusService.update_status",
            new=AsyncMock(return_value=True),
        ) as mock_update:
            await hitl_service._update_execution_status(
                execution_id="exec-123",
                status="waiting_for_approval",
                message="Waiting for approval",
            )

        mock_update.assert_awaited_once()
        kwargs = mock_update.await_args.kwargs
        assert kwargs["job_id"] == "exec-123"
        assert kwargs["status"] == "waiting_for_approval"
        assert kwargs["message"] == "Waiting for approval"
        # The caller's session is passed through, not a new one.
        assert kwargs["session"] is hitl_service.session

    @pytest.mark.asyncio
    async def test_update_execution_status_forwards_a_failure_message(
        self, hitl_service, mock_session
    ):
        """The owning service decides that a FAILED status stores the message."""
        with patch(
            "src.services.execution.status.ExecutionStatusService.update_status",
            new=AsyncMock(return_value=True),
        ) as mock_update:
            await hitl_service._update_execution_status(
                execution_id="exec-123",
                status=ExecutionStatus.FAILED.value,
                message="HITL gate failed",
            )

        kwargs = mock_update.await_args.kwargs
        assert kwargs["status"] == ExecutionStatus.FAILED.value
        assert kwargs["message"] == "HITL gate failed"

    @pytest.mark.asyncio
    async def test_update_execution_status_not_found(self, hitl_service, mock_session):
        """Test status update when execution not found."""
        with patch(
            "src.repositories.execution_history_repository.ExecutionHistoryRepository"
        ) as mock_repo_class:
            mock_repo = AsyncMock()
            mock_repo.get_execution_by_job_id.return_value = None
            mock_repo_class.return_value = mock_repo

            # Should not raise, just skip update
            await hitl_service._update_execution_status(
                execution_id="nonexistent", status="running"
            )

            mock_session.flush.assert_not_called()
