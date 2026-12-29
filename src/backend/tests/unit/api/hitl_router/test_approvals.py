"""HITL router: configuration, dependency providers, and the pending/single approval endpoints."""

from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock

import pytest

from src.api.hitl_router import (
    get_approval,
    get_hitl_service,
    get_hitl_webhook_service,
    get_pending_approvals,
    router,
)
from src.core.exceptions import KasalError, NotFoundError
from src.schemas.hitl import HITLApprovalListResponse, HITLApprovalStatusEnum
from src.services.hitl.service import HITLService, HITLServiceError
from src.services.hitl.webhook import HITLWebhookService
from src.utils.user_context import GroupContext


class TestRouterConfiguration:
    """Tests for router configuration."""

    def test_router_prefix(self):
        """Test that router has correct prefix."""
        assert router.prefix == "/hitl"

    def test_router_tags(self):
        """Test that router has correct tags."""
        assert "Human in the Loop" in router.tags


class TestDependencyProviders:
    """Tests for dependency providers."""

    @pytest.mark.asyncio
    async def test_get_hitl_service(self):
        """Test HITL service dependency provider."""
        mock_session = AsyncMock()
        service = await get_hitl_service(mock_session)
        assert isinstance(service, HITLService)
        assert service.session == mock_session

    @pytest.mark.asyncio
    async def test_get_hitl_webhook_service(self):
        """Test HITL webhook service dependency provider."""
        mock_session = AsyncMock()
        service = await get_hitl_webhook_service(mock_session)
        assert isinstance(service, HITLWebhookService)
        assert service.session == mock_session


class TestGetPendingApprovals:
    """Tests for get_pending_approvals endpoint."""

    @pytest.mark.asyncio
    async def test_get_pending_approvals_success(
        self,
        mock_hitl_service: AsyncMock,
        mock_group_context: GroupContext,
        sample_approval_list_response: HITLApprovalListResponse,
    ):
        """Test successful retrieval of pending approvals."""
        mock_hitl_service.get_pending_approvals.return_value = (
            sample_approval_list_response
        )

        result = await get_pending_approvals(
            service=mock_hitl_service,
            group_context=mock_group_context,
            limit=50,
            offset=0,
        )

        assert result.total == 1
        assert len(result.items) == 1
        assert result.items[0].status == HITLApprovalStatusEnum.PENDING
        mock_hitl_service.get_pending_approvals.assert_called_once_with(
            group_id=mock_group_context.primary_group_id,
            limit=50,
            offset=0,
        )

    @pytest.mark.asyncio
    async def test_get_pending_approvals_empty(
        self,
        mock_hitl_service: AsyncMock,
        mock_group_context: GroupContext,
    ):
        """Test retrieval when no pending approvals exist."""
        mock_hitl_service.get_pending_approvals.return_value = HITLApprovalListResponse(
            items=[],
            total=0,
            limit=50,
            offset=0,
        )

        result = await get_pending_approvals(
            service=mock_hitl_service,
            group_context=mock_group_context,
            limit=50,
            offset=0,
        )

        assert result.total == 0
        assert len(result.items) == 0

    @pytest.mark.asyncio
    async def test_get_pending_approvals_with_pagination(
        self,
        mock_hitl_service: AsyncMock,
        mock_group_context: GroupContext,
        sample_approval_list_response: HITLApprovalListResponse,
    ):
        """Test pagination parameters are passed correctly."""
        sample_approval_list_response.limit = 10
        sample_approval_list_response.offset = 20
        mock_hitl_service.get_pending_approvals.return_value = (
            sample_approval_list_response
        )

        result = await get_pending_approvals(
            service=mock_hitl_service,
            group_context=mock_group_context,
            limit=10,
            offset=20,
        )

        assert result.limit == 10
        assert result.offset == 20
        mock_hitl_service.get_pending_approvals.assert_called_once_with(
            group_id=mock_group_context.primary_group_id,
            limit=10,
            offset=20,
        )

    @pytest.mark.asyncio
    async def test_get_pending_approvals_service_error(
        self,
        mock_hitl_service: AsyncMock,
        mock_group_context: GroupContext,
    ):
        """Test handling of service error (500)."""
        mock_hitl_service.get_pending_approvals.side_effect = HITLServiceError(
            "Database connection failed"
        )

        with pytest.raises(KasalError) as exc_info:
            await get_pending_approvals(
                service=mock_hitl_service,
                group_context=mock_group_context,
                limit=50,
                offset=0,
            )

        assert exc_info.value.status_code == 500
        assert "Database connection failed" in exc_info.value.detail


class TestGetApproval:
    """Tests for get_approval endpoint."""

    @pytest.mark.asyncio
    async def test_get_approval_success(
        self,
        mock_hitl_service: AsyncMock,
        mock_group_context: GroupContext,
    ):
        """Test successful retrieval of a specific approval."""
        now = datetime.now(timezone.utc)
        mock_approval = MagicMock()
        mock_approval.id = 1
        mock_approval.execution_id = "exec-123"
        mock_approval.flow_id = "flow-456"
        mock_approval.gate_node_id = "gate-1"
        mock_approval.crew_sequence = 1
        mock_approval.status = "pending"
        mock_approval.gate_config = {"message": "Review output"}
        mock_approval.previous_crew_name = "Research Crew"
        mock_approval.previous_crew_output = "Research findings..."
        mock_approval.flow_state_snapshot = {"key": "value"}
        mock_approval.responded_by = None
        mock_approval.responded_at = None
        mock_approval.approval_comment = None
        mock_approval.rejection_reason = None
        mock_approval.rejection_action = None
        mock_approval.expires_at = now + timedelta(hours=1)
        mock_approval.is_expired = False
        mock_approval.created_at = now
        mock_approval.group_id = "test-group-123"

        mock_hitl_service.approval_repo = AsyncMock()
        mock_hitl_service.approval_repo.get_by_id = AsyncMock(
            return_value=mock_approval
        )

        result = await get_approval(
            approval_id=1,
            service=mock_hitl_service,
            group_context=mock_group_context,
        )

        assert result.id == 1
        assert result.execution_id == "exec-123"
        assert result.status == HITLApprovalStatusEnum.PENDING
        # Default (no view): full output returned unchanged.
        assert result.previous_crew_output == "Research findings..."
        mock_hitl_service.approval_repo.get_by_id.assert_called_once_with(
            1, mock_group_context.primary_group_id
        )

    @pytest.mark.asyncio
    async def test_get_approval_view_ui_strips_handoff_arrays(
        self,
        mock_hitl_service: AsyncMock,
        mock_group_context: GroupContext,
    ):
        """view=ui strips the downstream-handoff arrays (measures_json/mquery_json/
        relationships_json) but keeps proposed_config + summary."""
        import json as _json

        now = datetime.now(timezone.utc)
        full = {
            "proposed_config": {"join_key_map": {"a": 1}},
            "summary": {"total_keys": 26},
            "measure_usage_ranking": [{"measure_name": "m", "referenced_by": 3}],
            "measures_json": [{"measure_name": "x"}] * 100,
            "mquery_json": [{"table_name": "t"}] * 50,
            "relationships_json": [{"from": "a", "to": "b"}] * 20,
        }
        mock_approval = MagicMock()
        for attr, val in dict(
            id=1,
            execution_id="e",
            flow_id="f",
            gate_node_id="g",
            crew_sequence=1,
            status="pending",
            gate_config={},
            previous_crew_name="Config Gen",
            previous_crew_output=_json.dumps(full),
            flow_state_snapshot={},
            responded_by=None,
            responded_at=None,
            approval_comment=None,
            rejection_reason=None,
            rejection_action=None,
            expires_at=now + timedelta(hours=1),
            is_expired=False,
            created_at=now,
            group_id="test-group-123",
        ).items():
            setattr(mock_approval, attr, val)

        mock_hitl_service.approval_repo = AsyncMock()
        mock_hitl_service.approval_repo.get_by_id = AsyncMock(
            return_value=mock_approval
        )

        result = await get_approval(
            approval_id=1,
            service=mock_hitl_service,
            group_context=mock_group_context,
            view="ui",
        )

        projected = _json.loads(result.previous_crew_output)
        assert "proposed_config" in projected  # kept
        assert "summary" in projected  # kept
        assert "measure_usage_ranking" in projected  # kept (usage counter)
        assert "measures_json" not in projected  # stripped
        assert "mquery_json" not in projected  # stripped
        assert "relationships_json" not in projected  # stripped
        # has-flag stays true; size reflects the projected (smaller) output.
        assert result.has_previous_crew_output is True
        assert result.previous_crew_output_size == len(result.previous_crew_output)

    @pytest.mark.asyncio
    async def test_get_approval_view_ui_leaves_validator_output_intact(
        self,
        mock_hitl_service: AsyncMock,
        mock_group_context: GroupContext,
    ):
        """A validator gate output (yaml/sql/stats) has none of the strip keys,
        so view=ui returns it unchanged."""
        import json as _json

        now = datetime.now(timezone.utc)
        validator_out = {"yaml": {"t": "..."}, "sql": {"t": "..."}, "stats": {}}
        mock_approval = MagicMock()
        for attr, val in dict(
            id=2,
            execution_id="e",
            flow_id="f",
            gate_node_id="g",
            crew_sequence=2,
            status="pending",
            gate_config={},
            previous_crew_name="Validator",
            previous_crew_output=_json.dumps(validator_out),
            flow_state_snapshot={},
            responded_by=None,
            responded_at=None,
            approval_comment=None,
            rejection_reason=None,
            rejection_action=None,
            expires_at=now + timedelta(hours=1),
            is_expired=False,
            created_at=now,
            group_id="test-group-123",
        ).items():
            setattr(mock_approval, attr, val)
        mock_hitl_service.approval_repo = AsyncMock()
        mock_hitl_service.approval_repo.get_by_id = AsyncMock(
            return_value=mock_approval
        )

        result = await get_approval(
            approval_id=2,
            service=mock_hitl_service,
            group_context=mock_group_context,
            view="ui",
        )
        assert _json.loads(result.previous_crew_output) == validator_out

    @pytest.mark.asyncio
    async def test_get_approval_not_found(
        self,
        mock_hitl_service: AsyncMock,
        mock_group_context: GroupContext,
    ):
        """Test retrieval of non-existent approval (404)."""
        mock_hitl_service.approval_repo = AsyncMock()
        mock_hitl_service.approval_repo.get_by_id = AsyncMock(return_value=None)

        with pytest.raises(NotFoundError) as exc_info:
            await get_approval(
                approval_id=999,
                service=mock_hitl_service,
                group_context=mock_group_context,
            )

        assert exc_info.value.status_code == 404
        assert "Approval 999 not found" in exc_info.value.detail

    @pytest.mark.asyncio
    async def test_get_approval_service_error(
        self,
        mock_hitl_service: AsyncMock,
        mock_group_context: GroupContext,
    ):
        """Test handling of service error (500)."""
        mock_hitl_service.approval_repo = AsyncMock()
        mock_hitl_service.approval_repo.get_by_id = AsyncMock(
            side_effect=HITLServiceError("Database error")
        )

        with pytest.raises(KasalError) as exc_info:
            await get_approval(
                approval_id=1,
                service=mock_hitl_service,
                group_context=mock_group_context,
            )

        assert exc_info.value.status_code == 500
        assert "Database error" in exc_info.value.detail
