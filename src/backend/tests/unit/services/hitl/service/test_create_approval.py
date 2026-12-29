"""HITLService construction and approval-request creation."""

from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch

import pytest
from sqlalchemy.exc import SQLAlchemyError

from src.models.execution_status import ExecutionStatus
from src.models.hitl_approval import HITLApprovalStatus
from src.services.hitl.service import HITLService, HITLServiceError

from .support import MockHITLApproval


class TestHITLServiceInit:
    """Test cases for HITLService initialization."""

    def test_init_with_session_only(self, mock_session):
        """Test initialization with session creates default repositories."""
        with (
            patch(
                "src.services.hitl.service.HITLApprovalRepository"
            ) as mock_repo_class,
            patch(
                "src.services.hitl.service.HITLWebhookRepository"
            ) as mock_webhook_class,
        ):
            service = HITLService(session=mock_session)

            mock_repo_class.assert_called_once_with(mock_session)
            mock_webhook_class.assert_called_once_with(mock_session)
            assert service.session == mock_session

    def test_init_with_custom_repositories(
        self, mock_session, mock_approval_repository, mock_webhook_repository
    ):
        """Test initialization with custom repositories."""
        service = HITLService(
            session=mock_session,
            approval_repository=mock_approval_repository,
            webhook_repository=mock_webhook_repository,
        )

        assert service.approval_repo == mock_approval_repository
        assert service.webhook_repo == mock_webhook_repository


class TestCreateApprovalRequest:
    """Test cases for create_approval_request method."""

    @pytest.mark.asyncio
    async def test_create_approval_request_success(
        self, hitl_service, mock_approval_repository, gate_config
    ):
        """Test successful approval request creation."""
        created_approval = MockHITLApproval()
        mock_approval_repository.create.return_value = created_approval

        with patch.object(
            hitl_service, "_update_execution_status", new_callable=AsyncMock
        ):
            result = await hitl_service.create_approval_request(
                execution_id="exec-123",
                flow_id="flow-456",
                gate_node_id="gate-1",
                crew_sequence=1,
                gate_config=gate_config,
                group_id="group-123",
                previous_crew_name="Research Crew",
                previous_crew_output="Research findings...",
                flow_state_snapshot={"key": "value"},
            )

            assert result == created_approval
            mock_approval_repository.create.assert_called_once()

            # Verify the approval was created with correct attributes
            call_args = mock_approval_repository.create.call_args[0][0]
            assert call_args.execution_id == "exec-123"
            assert call_args.flow_id == "flow-456"
            assert call_args.gate_node_id == "gate-1"
            assert call_args.crew_sequence == 1
            assert call_args.status == HITLApprovalStatus.PENDING
            assert call_args.group_id == "group-123"

    @pytest.mark.asyncio
    async def test_create_approval_request_updates_execution_status(
        self, hitl_service, mock_approval_repository, gate_config
    ):
        """Test that creation updates execution status to WAITING_FOR_APPROVAL."""
        created_approval = MockHITLApproval()
        mock_approval_repository.create.return_value = created_approval

        with patch.object(
            hitl_service, "_update_execution_status", new_callable=AsyncMock
        ) as mock_update_status:
            await hitl_service.create_approval_request(
                execution_id="exec-123",
                flow_id="flow-456",
                gate_node_id="gate-1",
                crew_sequence=1,
                gate_config=gate_config,
                group_id="group-123",
            )

            mock_update_status.assert_called_once_with(
                execution_id="exec-123",
                status=ExecutionStatus.WAITING_FOR_APPROVAL.value,
                message="Waiting for approval at gate: gate-1",
            )

    @pytest.mark.asyncio
    async def test_create_approval_request_with_custom_timeout(
        self, hitl_service, mock_approval_repository
    ):
        """Test approval creation with custom timeout."""
        custom_gate_config = {
            "message": "Review",
            "timeout_seconds": 7200,  # 2 hours
            "timeout_action": "fail",
        }
        created_approval = MockHITLApproval()
        mock_approval_repository.create.return_value = created_approval

        with patch.object(
            hitl_service, "_update_execution_status", new_callable=AsyncMock
        ):
            await hitl_service.create_approval_request(
                execution_id="exec-123",
                flow_id="flow-456",
                gate_node_id="gate-1",
                crew_sequence=1,
                gate_config=custom_gate_config,
                group_id="group-123",
            )

            call_args = mock_approval_repository.create.call_args[0][0]
            # Verify expiration time is approximately 2 hours from now
            expected_expiry = datetime.now(timezone.utc) + timedelta(seconds=7200)
            actual_expiry = call_args.expires_at
            time_diff = abs((expected_expiry - actual_expiry).total_seconds())
            assert time_diff < 5  # Within 5 seconds tolerance

    @pytest.mark.asyncio
    async def test_create_approval_request_database_error(
        self, hitl_service, mock_approval_repository, gate_config
    ):
        """Test approval creation handles database errors."""
        mock_approval_repository.create.side_effect = SQLAlchemyError("Database error")

        with pytest.raises(HITLServiceError) as exc_info:
            await hitl_service.create_approval_request(
                execution_id="exec-123",
                flow_id="flow-456",
                gate_node_id="gate-1",
                crew_sequence=1,
                gate_config=gate_config,
                group_id="group-123",
            )

        assert "Failed to create approval request" in str(exc_info.value)
