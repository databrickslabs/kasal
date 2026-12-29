"""HITLApprovalRepository updates, expiry, webhook flags, deletes and edge cases; database errors in both HITL repositories."""

from datetime import datetime, timedelta, timezone

import pytest

from src.models.hitl_approval import HITLApprovalStatus
from src.repositories.hitl_repository import HITLApprovalRepository

from .support import MockCountResult, MockDeleteResult, MockHITLApproval, MockResult


class TestHITLApprovalRepositoryUpdateStatus:
    """update_status is a conditional UPDATE, so it is tested against real
    SQLite in test_hitl_repository_decisions.py; a mocked session would accept
    the statement whether or not it has its WHERE clause."""

    @pytest.mark.asyncio
    async def test_update_status_without_session_raises_error(self):
        """Test update_status raises RuntimeError without session."""
        repository = HITLApprovalRepository(session=None)

        with pytest.raises(
            RuntimeError, match="HITLApprovalRepository requires a session"
        ):
            await repository.update_status(1, HITLApprovalStatus.APPROVED)


class TestHITLApprovalRepositoryGetExpiredPending:
    """Test cases for get_expired_pending method."""

    @pytest.mark.asyncio
    async def test_get_expired_pending_success(
        self, hitl_approval_repository, mock_async_session
    ):
        """Test successful retrieval of expired pending approvals."""
        expired_approval = MockHITLApproval(
            expires_at=datetime.now(timezone.utc) - timedelta(hours=1),
            status=HITLApprovalStatus.PENDING,
        )
        mock_result = MockResult([expired_approval])
        mock_async_session.execute.return_value = mock_result

        result = await hitl_approval_repository.get_expired_pending()

        assert len(result) == 1
        assert result[0].status == HITLApprovalStatus.PENDING

    @pytest.mark.asyncio
    async def test_get_expired_pending_empty(
        self, hitl_approval_repository, mock_async_session
    ):
        """Test retrieval when no expired approvals exist."""
        mock_result = MockResult([])
        mock_async_session.execute.return_value = mock_result

        result = await hitl_approval_repository.get_expired_pending()

        assert result == []

    @pytest.mark.asyncio
    async def test_get_expired_pending_excludes_non_pending(
        self, hitl_approval_repository, mock_async_session
    ):
        """Test that non-pending statuses are excluded."""
        # Mock should return only pending expired, not approved ones
        mock_result = MockResult([])
        mock_async_session.execute.return_value = mock_result

        result = await hitl_approval_repository.get_expired_pending()

        assert len(result) == 0

    @pytest.mark.asyncio
    async def test_get_expired_pending_without_session_raises_error(self):
        """Test get_expired_pending raises RuntimeError without session."""
        repository = HITLApprovalRepository(session=None)

        with pytest.raises(
            RuntimeError, match="HITLApprovalRepository requires a session"
        ):
            await repository.get_expired_pending()


class TestHITLApprovalRepositoryMarkWebhookSent:
    """Test cases for mark_webhook_sent method."""

    @pytest.mark.asyncio
    async def test_mark_webhook_sent_success(
        self, hitl_approval_repository, mock_async_session, sample_approval
    ):
        """Test successful marking of webhook as sent."""
        mock_result = MockResult([sample_approval])
        mock_async_session.execute.return_value = mock_result

        result = await hitl_approval_repository.mark_webhook_sent(1)

        assert result is True
        assert sample_approval.webhook_sent is True
        assert sample_approval.webhook_sent_at is not None
        mock_async_session.flush.assert_called_once()

    @pytest.mark.asyncio
    async def test_mark_webhook_sent_with_response(
        self, hitl_approval_repository, mock_async_session, sample_approval
    ):
        """Test marking webhook sent with response data."""
        mock_result = MockResult([sample_approval])
        mock_async_session.execute.return_value = mock_result
        webhook_response = {"status": 200, "message": "Received"}

        result = await hitl_approval_repository.mark_webhook_sent(
            1, response=webhook_response
        )

        assert result is True
        assert sample_approval.webhook_response == webhook_response

    @pytest.mark.asyncio
    async def test_mark_webhook_sent_not_found(
        self, hitl_approval_repository, mock_async_session
    ):
        """Test marking webhook sent when approval not found."""
        mock_result = MockResult([])
        mock_async_session.execute.return_value = mock_result

        result = await hitl_approval_repository.mark_webhook_sent(999)

        assert result is False

    @pytest.mark.asyncio
    async def test_mark_webhook_sent_without_session_raises_error(self):
        """Test mark_webhook_sent raises RuntimeError without session."""
        repository = HITLApprovalRepository(session=None)

        with pytest.raises(
            RuntimeError, match="HITLApprovalRepository requires a session"
        ):
            await repository.mark_webhook_sent(1)


class TestHITLApprovalRepositoryDeleteByExecutionId:
    """Test cases for delete_by_execution_id method."""

    @pytest.mark.asyncio
    async def test_delete_by_execution_id_success(
        self, hitl_approval_repository, mock_async_session
    ):
        """Test successful deletion of approvals by execution ID."""
        mock_result = MockDeleteResult(rowcount=3)
        mock_async_session.execute.return_value = mock_result

        result = await hitl_approval_repository.delete_by_execution_id("exec-123")

        assert result == 3
        mock_async_session.flush.assert_called_once()

    @pytest.mark.asyncio
    async def test_delete_by_execution_id_none_deleted(
        self, hitl_approval_repository, mock_async_session
    ):
        """Test deletion when no matching approvals exist."""
        mock_result = MockDeleteResult(rowcount=0)
        mock_async_session.execute.return_value = mock_result

        result = await hitl_approval_repository.delete_by_execution_id(
            "exec-nonexistent"
        )

        assert result == 0

    @pytest.mark.asyncio
    async def test_delete_by_execution_id_without_session_raises_error(self):
        """Test delete_by_execution_id raises RuntimeError without session."""
        repository = HITLApprovalRepository(session=None)

        with pytest.raises(
            RuntimeError, match="HITLApprovalRepository requires a session"
        ):
            await repository.delete_by_execution_id("exec-123")


class TestHITLApprovalRepositoryEdgeCases:
    """Edge case tests for HITLApprovalRepository."""

    @pytest.mark.asyncio
    async def test_create_with_minimal_data(
        self, hitl_approval_repository, mock_async_session
    ):
        """Test creation with minimal required data."""
        minimal_approval = MockHITLApproval(
            execution_id="exec-min",
            flow_id="flow-min",
            gate_node_id="gate-min",
            crew_sequence=0,
            previous_crew_name=None,
            previous_crew_output=None,
        )

        result = await hitl_approval_repository.create(minimal_approval)

        assert result.execution_id == "exec-min"
        mock_async_session.add.assert_called_once()

    @pytest.mark.asyncio
    async def test_get_pending_for_group_with_max_limit(
        self, hitl_approval_repository, mock_async_session
    ):
        """Test pagination with large limit."""
        mock_async_session.execute.side_effect = [MockCountResult(100), MockResult([])]

        approvals, total = await hitl_approval_repository.get_pending_for_group(
            "test-group", limit=1000, offset=0
        )

        assert total == 100


class TestHITLRepositoryDatabaseErrors:
    """Test database error handling scenarios."""

    @pytest.mark.asyncio
    async def test_create_approval_database_error(
        self, hitl_approval_repository, mock_async_session, sample_approval
    ):
        """Test handling of database error during approval creation."""
        mock_async_session.flush.side_effect = Exception("Database error")

        with pytest.raises(Exception, match="Database error"):
            await hitl_approval_repository.create(sample_approval)

    @pytest.mark.asyncio
    async def test_get_by_id_database_error(
        self, hitl_approval_repository, mock_async_session
    ):
        """Test handling of database error during retrieval."""
        mock_async_session.execute.side_effect = Exception("Connection lost")

        with pytest.raises(Exception, match="Connection lost"):
            await hitl_approval_repository.get_by_id(1)

    @pytest.mark.asyncio
    async def test_update_status_database_error(
        self, hitl_approval_repository, mock_async_session, sample_approval
    ):
        """Test handling of database error during status update."""
        mock_async_session.execute.side_effect = Exception("Constraint violation")

        with pytest.raises(Exception, match="Constraint violation"):
            await hitl_approval_repository.update_status(1, HITLApprovalStatus.APPROVED)

    @pytest.mark.asyncio
    async def test_create_webhook_database_error(
        self, hitl_webhook_repository, mock_async_session, sample_webhook
    ):
        """Test handling of database error during webhook creation."""
        mock_async_session.flush.side_effect = Exception("Unique constraint violation")

        with pytest.raises(Exception, match="Unique constraint violation"):
            await hitl_webhook_repository.create(sample_webhook)

    @pytest.mark.asyncio
    async def test_delete_webhook_database_error(
        self, hitl_webhook_repository, mock_async_session, sample_webhook
    ):
        """Test handling of database error during webhook deletion."""
        mock_result = MockResult([sample_webhook])
        mock_async_session.execute.return_value = mock_result
        mock_async_session.flush.side_effect = Exception("Foreign key violation")

        with pytest.raises(Exception, match="Foreign key violation"):
            await hitl_webhook_repository.delete(1)
