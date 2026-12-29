"""FlowMethodFactory.create_hitl_gate_method: approval gates, resume and pause paths."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.flow_builder.modules.flow_methods import FlowMethodFactory


class TestFlowMethodFactoryCreateHitlGate:
    """Tests for FlowMethodFactory.create_hitl_gate_method."""

    def test_creates_callable(self):
        method = FlowMethodFactory.create_hitl_gate_method(
            method_name="hitl_gate_0",
            gate_node_id="gate-node-1",
            gate_config={"message": "Please review"},
            previous_method_name="starting_point_0",
            crew_sequence=0,
            callbacks={"job_id": "job-1"},
            group_context=None,
        )
        assert callable(method)

    @pytest.mark.asyncio
    async def test_hitl_gate_no_job_id_raises(self):
        method = FlowMethodFactory.create_hitl_gate_method(
            method_name="hitl_gate_0",
            gate_node_id="gate-1",
            gate_config={},
            previous_method_name="starting_point_0",
            crew_sequence=0,
            callbacks={},  # No job_id
            group_context=None,
        )

        mock_self = MagicMock()
        mock_self.state = {}

        with pytest.raises(ValueError, match="job_id"):
            await method._meth(mock_self, previous_output=None)

    @pytest.mark.asyncio
    async def test_hitl_gate_no_group_id_raises(self):
        method = FlowMethodFactory.create_hitl_gate_method(
            method_name="hitl_gate_0",
            gate_node_id="gate-1",
            gate_config={},
            previous_method_name="starting_point_0",
            crew_sequence=0,
            callbacks={"job_id": "job-1"},
            group_context=None,  # No group_context
        )

        mock_self = MagicMock()
        mock_self.state = {}

        with pytest.raises(ValueError, match="group_id"):
            await method._meth(mock_self, previous_output=None)

    def _make_session_ctx(self):
        mock_session_ctx = MagicMock()
        mock_session = AsyncMock()
        mock_session_ctx.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session_ctx.__aexit__ = AsyncMock(return_value=False)
        return mock_session_ctx

    @pytest.mark.asyncio
    async def test_hitl_gate_approved_returns_previous_output(self):
        """When gate already has an APPROVED approval, passes through to next step."""
        from src.models.hitl_approval import HITLApprovalStatus

        group_ctx = MagicMock()
        group_ctx.primary_group_id = "g1"

        method = FlowMethodFactory.create_hitl_gate_method(
            method_name="hitl_gate_0",
            gate_node_id="gate-1",
            gate_config={},
            previous_method_name="starting_point_0",
            crew_sequence=0,
            callbacks={"job_id": "job-1", "flow_id": "flow-1"},
            group_context=group_ctx,
        )

        mock_self = MagicMock()
        mock_self.state = {}

        approved = MagicMock()
        approved.gate_node_id = "gate-1"
        approved.status = HITLApprovalStatus.APPROVED
        approved.id = "approved-1"
        approved.responded_by = "user@example.com"
        approved.responded_at = "2024-01-01"

        session_ctx = self._make_session_ctx()

        with (
            patch("src.db.session.get_isolated_db_session", return_value=session_ctx),
            patch("src.services.hitl.service.HITLService") as MockRepo,
            patch(
                "src.services.execution.run_records.RunRecordService"
            ) as MockExecRepo,
        ):

            repo_instance = MagicMock()
            repo_instance.get_approvals_for_execution = AsyncMock(
                return_value=[approved]
            )
            MockRepo.return_value = repo_instance

            exec_repo_inst = MagicMock()
            exec_repo_inst.get_run_by_job_id = AsyncMock(return_value=None)
            MockExecRepo.return_value = exec_repo_inst

            result = await method._meth(mock_self, previous_output="prev data")

        assert result == "prev data"

    @pytest.mark.asyncio
    async def test_hitl_gate_approved_with_edited_config(self):
        """When approved with edited_config, returns edited config JSON."""
        from src.models.hitl_approval import HITLApprovalStatus

        group_ctx = MagicMock()
        group_ctx.primary_group_id = "g1"

        method = FlowMethodFactory.create_hitl_gate_method(
            method_name="hitl_gate_0",
            gate_node_id="gate-1",
            gate_config={},
            previous_method_name="starting_point_0",
            crew_sequence=0,
            callbacks={"job_id": "job-1", "flow_id": "flow-1"},
            group_context=group_ctx,
        )

        mock_self = MagicMock()
        mock_self.state = {}

        approved = MagicMock()
        approved.gate_node_id = "gate-1"
        approved.status = HITLApprovalStatus.APPROVED
        approved.id = "approved-1"

        execution = MagicMock()
        execution.checkpoint_data = {
            "edited_config": {"key": "edited_value"},
            # Saved while this gate's approval was pending (see test_gate_edits).
            "edited_config_gate": {
                "approval_id": "approved-1",
                "gate_node_id": "gate-1",
            },
        }

        session_ctx = self._make_session_ctx()

        with (
            patch("src.db.session.get_isolated_db_session", return_value=session_ctx),
            patch("src.services.hitl.service.HITLService") as MockRepo,
            patch(
                "src.services.execution.run_records.RunRecordService"
            ) as MockExecRepo,
        ):

            repo_instance = MagicMock()
            repo_instance.get_approvals_for_execution = AsyncMock(
                return_value=[approved]
            )
            MockRepo.return_value = repo_instance

            exec_repo_inst = MagicMock()
            exec_repo_inst.get_run_by_job_id = AsyncMock(return_value=execution)
            MockExecRepo.return_value = exec_repo_inst

            result = await method._meth(mock_self, previous_output="prev data")

        import json

        assert result == json.dumps({"key": "edited_value"})

    @pytest.mark.asyncio
    async def test_hitl_gate_creates_approval_and_raises(self):
        """When no approved approval, creates one and raises FlowPausedForApprovalException."""
        from src.services.flow_builder.exceptions import FlowPausedForApprovalException

        group_ctx = MagicMock()
        group_ctx.primary_group_id = "g1"

        method = FlowMethodFactory.create_hitl_gate_method(
            method_name="hitl_gate_0",
            gate_node_id="gate-1",
            gate_config={"message": "Approve me"},
            previous_method_name="starting_point_0",
            crew_sequence=0,
            callbacks={"job_id": "job-1", "flow_id": "flow-1"},
            group_context=group_ctx,
        )

        mock_self = MagicMock()
        mock_self.state = SimpleNamespace(id="state-uuid-1")

        approval = MagicMock()
        approval.id = "new-approval-1"
        approval.expires_at = "2099-01-01"

        session_ctx = self._make_session_ctx()

        with (
            patch("src.db.session.get_isolated_db_session", return_value=session_ctx),
            # ONE patch: the gate both reads approvals and creates one through
            # HITLService, so patching it twice made the second win and dropped the
            # read stub.
            patch("src.services.hitl.service.HITLService") as MockHITLSvc,
            patch("src.services.hitl.webhook.HITLWebhookService") as MockWebhook,
        ):

            hitl_svc_instance = MagicMock()
            hitl_svc_instance.get_approvals_for_execution = AsyncMock(return_value=[])
            hitl_svc_instance.create_approval_request = AsyncMock(return_value=approval)
            MockHITLSvc.return_value = hitl_svc_instance

            webhook_instance = MagicMock()
            webhook_instance.send_gate_reached_notification = AsyncMock()
            MockWebhook.return_value = webhook_instance

            with pytest.raises(FlowPausedForApprovalException) as exc_info:
                await method._meth(mock_self, previous_output="crew output")

        assert exc_info.value.gate_node_id == "gate-1"
        assert exc_info.value.approval_id == "new-approval-1"

    @pytest.mark.asyncio
    async def test_hitl_gate_fallback_flow_uuid_generated(self):
        """When state has no id, a flow_uuid should be generated."""
        from src.services.flow_builder.exceptions import FlowPausedForApprovalException

        group_ctx = MagicMock()
        group_ctx.primary_group_id = "g1"

        method = FlowMethodFactory.create_hitl_gate_method(
            method_name="hitl_gate_0",
            gate_node_id="gate-1",
            gate_config={},
            previous_method_name="starting_point_0",
            crew_sequence=0,
            callbacks={"job_id": "job-1", "flow_id": None},
            group_context=group_ctx,
        )

        mock_self = MagicMock()
        mock_self.state = {}  # Dict state with no 'id'

        approval = MagicMock()
        approval.id = "appr-2"
        approval.expires_at = "2099-01-01"

        session_ctx = self._make_session_ctx()

        with (
            patch("src.db.session.get_isolated_db_session", return_value=session_ctx),
            # ONE patch: the gate both reads approvals and creates one through
            # HITLService, so patching it twice made the second win and dropped the
            # read stub.
            patch("src.services.hitl.service.HITLService") as MockHITLSvc,
            patch("src.services.hitl.webhook.HITLWebhookService") as MockWebhook,
        ):

            hitl_svc_instance = MagicMock()
            hitl_svc_instance.get_approvals_for_execution = AsyncMock(return_value=[])
            hitl_svc_instance.create_approval_request = AsyncMock(return_value=approval)
            MockHITLSvc.return_value = hitl_svc_instance

            webhook_instance = MagicMock()
            webhook_instance.send_gate_reached_notification = AsyncMock()
            MockWebhook.return_value = webhook_instance

            with pytest.raises(FlowPausedForApprovalException) as exc_info:
                await method._meth(mock_self, previous_output=None)

        # flow_uuid should have been generated (not None)
        assert exc_info.value.flow_uuid is not None
