"""The flow's HITL gate (flow_hitl_gate)."""

from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.flow_builder.exceptions import FlowPausedForApprovalException
from src.services.flow_builder.modules import flow_hitl_gate as gate


def _gate(callbacks=None, group_context=None):
    return gate.create_hitl_gate_method(
        method_name="hitl_gate_0",
        gate_node_id="gate-1",
        gate_config={"message": "Approve me", "allowed_approvers": ["a@example.com"]},
        previous_method_name="starting_point_0",
        crew_sequence=1,
        callbacks=callbacks if callbacks is not None else {"job_id": "job-1"},
        group_context=(
            group_context
            if group_context is not None
            else SimpleNamespace(primary_group_id="grp-1")
        ),
    )


def _session_events():
    events: list[str] = []
    session = MagicMock()
    session.commit = AsyncMock(side_effect=lambda: events.append("commit"))

    @asynccontextmanager
    async def isolated():
        yield session

    return events, session, isolated


class TestTheGatePauses:
    @pytest.mark.asyncio
    async def test_the_webhook_sent_flag_is_committed(self):
        """The webhook sender marks the approval webhook_sent with a flush; the
        gate used to commit only BEFORE sending, so closing the session rolled the
        flag back."""
        events, _, isolated = _session_events()
        approval = SimpleNamespace(id=7, expires_at="2099-01-01")
        service = MagicMock()
        service.get_approvals_for_execution = AsyncMock(return_value=[])
        service.create_approval_request = AsyncMock(return_value=approval)
        webhook = MagicMock()
        webhook.send_gate_reached_notification = AsyncMock(
            side_effect=lambda **_: events.append("webhook")
        )
        with (
            patch("src.db.session.get_isolated_db_session", isolated),
            patch("src.services.hitl.service.HITLService", return_value=service),
            patch("src.services.hitl.webhook.HITLWebhookService", return_value=webhook),
        ):
            with pytest.raises(FlowPausedForApprovalException) as paused:
                await _gate()._meth(SimpleNamespace(state={"id": "s-1"}), "out")

        assert events == ["commit", "webhook", "commit"]
        assert paused.value.approval_id == 7
        assert paused.value.flow_uuid == "s-1"
        assert paused.value.message == "Approve me"
        webhook.send_gate_reached_notification.assert_awaited_once_with(
            approval=approval, approval_url="/flows/approvals/7"
        )
        created = service.create_approval_request.call_args.kwargs
        assert created["group_id"] == "grp-1"
        assert created["previous_crew_output"] == "out"

    @pytest.mark.asyncio
    async def test_an_approved_gate_hands_on_the_edit_saved_at_it(self):
        _, _, isolated = _session_events()
        approved = SimpleNamespace(
            id=3,
            gate_node_id="gate-1",
            status="APPROVED",
            responded_by="a@example.com",
            responded_at="now",
        )
        service = MagicMock()
        service.get_approvals_for_execution = AsyncMock(return_value=[approved])
        run = SimpleNamespace(checkpoint_data={"edited_config": {"k": 1}})
        records = MagicMock()
        records.get_run_by_job_id = AsyncMock(return_value=run)
        with (
            patch("src.db.session.get_isolated_db_session", isolated),
            patch("src.services.hitl.service.HITLService", return_value=service),
            patch(
                "src.services.execution.run_records.RunRecordService",
                return_value=records,
            ),
            patch(
                "src.models.hitl_approval.HITLApprovalStatus",
                SimpleNamespace(APPROVED="APPROVED"),
            ),
            patch(
                "src.services.flow_builder.modules.gate_edits.edit_for_gate",
                return_value='{"k": 1}',
            ) as edit_for_gate,
        ):
            handed_on = await _gate()._meth(SimpleNamespace(state={}), "crew output")

        assert handed_on == '{"k": 1}'
        edit_for_gate.assert_called_once_with({"edited_config": {"k": 1}}, "gate-1", 3)

    @pytest.mark.asyncio
    async def test_without_a_job_the_gate_refuses(self):
        with pytest.raises(ValueError, match="job_id"):
            await _gate(callbacks={})._meth(SimpleNamespace(state={}))

    @pytest.mark.asyncio
    async def test_without_a_group_the_gate_refuses(self):
        context = SimpleNamespace(primary_group_id=None, group_ids=["grp-2"])
        with pytest.raises(ValueError, match="group_id"):
            await _gate(group_context=context)._meth(SimpleNamespace(state={}))


class TestHelpers:
    def test_the_group_is_the_primary_one_when_the_context_has_that_field(self):
        assert gate._group_id(SimpleNamespace(primary_group_id="p")) == "p"
        assert gate._group_id(SimpleNamespace(primary_group_id=None)) is None
        assert gate._group_id(SimpleNamespace(group_ids=["g1", "g2"])) == "g1"
        assert gate._group_id(SimpleNamespace(group_ids=[])) is None

    def test_the_flow_uuid_is_the_states_id(self):
        assert gate._flow_uuid(SimpleNamespace(state=SimpleNamespace(id="i"))) == "i"
        assert gate._flow_uuid(SimpleNamespace(state={"id": "d"})) == "d"

    def test_a_missing_id_is_generated_and_stored(self):
        state: dict[str, object] = {}
        generated = gate._flow_uuid(SimpleNamespace(state=state))
        assert state["id"] == generated and len(generated) == 36

    def test_a_state_that_refuses_the_id_still_gets_one(self):
        class Frozen:
            id = None

            def __setattr__(self, name, value):
                raise TypeError("frozen")

        generated = gate._flow_uuid(SimpleNamespace(state=Frozen()))
        assert len(generated) == 36

    def test_previous_crew_output(self):
        assert gate._previous_crew_output(None) is None
        assert gate._previous_crew_output("text") == "text"
        assert gate._previous_crew_output(SimpleNamespace(raw="raw")) == "raw"
        assert gate._previous_crew_output(12) == "12"
