"""A flow's HITL gate: the method that pauses a flow for a human's approval.

The gate listens to the crew before it. On a resumed run whose approval for this
gate is already APPROVED it passes on (the edit saved at this gate, else the
crew's output). Otherwise it records an approval request, notifies the
webhooks and raises ``FlowPausedForApprovalException``, which pauses the flow
until someone answers.
"""

import uuid
from collections.abc import Mapping
from typing import Optional

from src.core.logger import LoggerManager
from src.services.flow_builder.modules.crew_completion import completed_sequence
from src.services.flow_builder.modules.flow_conditions import state_snapshot
from src.services.flow_builder.runtime import listen

logger = LoggerManager.get_instance().flow


def _group_id(group_context: object) -> Optional[str]:
    """The context's primary group; its first group only when it has no
    ``primary_group_id`` attribute at all."""
    if hasattr(group_context, "primary_group_id"):
        primary = getattr(group_context, "primary_group_id", None)
        return str(primary) if primary else None
    group_ids = getattr(group_context, "group_ids", None)
    if isinstance(group_ids, (list, tuple)) and group_ids:
        return str(group_ids[0])
    return None


def _previous_crew_output(previous_output: object) -> Optional[str]:
    if not previous_output:
        return None
    if isinstance(previous_output, str):
        return previous_output
    raw = getattr(previous_output, "raw", None)
    return str(raw) if raw is not None else str(previous_output)


def _flow_uuid(flow: object) -> str:
    """The flow state's id, which the checkpoint resumes by; a new one, stored in
    the state, when it has none."""
    state = getattr(flow, "state", None)
    found = getattr(state, "id", None)
    if not found and isinstance(state, dict):
        found = state.get("id")
    if found:
        logger.info("   ✅ Extracted flow_uuid from the flow state: %s", found)
        return str(found)
    generated = str(uuid.uuid4())
    logger.warning(
        "   ⚠️ No state.id found - generated fallback flow_uuid: %s", generated
    )
    try:
        if isinstance(state, dict):
            state["id"] = generated
        elif state is not None:
            state.id = generated
    except (AttributeError, TypeError, ValueError) as exc:
        # A slotted or frozen state object cannot take an id (pydantic's
        # ValidationError is a ValueError).
        logger.warning("   Could not store flow_uuid in state: %s", exc)
    return generated


async def _approved_pass_through(
    job_id: str,
    group_id: str,
    gate_node_id: str,
    previous_output: object,
) -> tuple[bool, object]:
    """``(True, what to hand on)`` when this gate's approval is already APPROVED.

    That is a resumed run passing the gate again: it hands on the edit saved under
    THIS approval, never one saved at another gate (see gate_edits), else the
    crew's output.
    """
    from src.db.session import get_isolated_db_session
    from src.models.hitl_approval import HITLApprovalStatus
    from src.services.execution.run_records import RunRecordService
    from src.services.flow_builder.modules.gate_edits import edit_for_gate
    from src.services.hitl.service import HITLService

    async with get_isolated_db_session() as session:
        approvals = await HITLService(session).get_approvals_for_execution(
            job_id, group_id
        )
        approved = next(
            (
                approval
                for approval in approvals
                if approval.gate_node_id == gate_node_id
                and approval.status == HITLApprovalStatus.APPROVED
            ),
            None,
        )
        if approved is None:
            return False, None
        logger.info("=" * 80)
        logger.info("✅ HITL GATE ALREADY APPROVED: %s", gate_node_id)
        logger.info("   Approval ID: %s", approved.id)
        logger.info("   Approved by: %s", approved.responded_by)
        logger.info("   Approved at: %s", approved.responded_at)
        logger.info("   Passing through to next step...")
        logger.info("=" * 80)
        execution = await RunRecordService(session).get_run_by_job_id(job_id)
        edited = edit_for_gate(
            getattr(execution, "checkpoint_data", None), gate_node_id, approved.id
        )
        if edited is not None:
            logger.info("   📝 Using the edit saved at this gate")
            return True, edited
        return True, previous_output


def create_hitl_gate_method(
    method_name: str,
    gate_node_id: str,
    gate_config: dict[str, object],
    previous_method_name: str,
    crew_sequence: int,
    callbacks: Optional[Mapping[str, object]] = None,
    group_context: object = None,
) -> object:  # a runtime-tagged flow method (see runtime.flow.listen)
    """The gate method: it listens to ``previous_method_name`` and pauses there.

    ``gate_config`` holds the approver's ``message``, ``timeout_seconds``,
    ``timeout_action`` (auto_reject, fail), ``require_comment`` and
    ``allowed_approvers``. ``callbacks`` carries the run's ``job_id`` and
    ``flow_id``; the approval is scoped to the group in ``group_context``.
    """

    @listen(previous_method_name)
    async def hitl_gate_method(self: object, previous_output: object = None) -> object:
        """HITL gate method - pauses flow for human approval."""
        # get_isolated_db_session, NOT routed_scoped_session: the gate runs
        # inside kickoff_async's concurrent asyncio.gather fan-out, and
        # routed_scoped_session reuses whatever session is in _request_session
        # for this branch — one an outer block already committed/closed, or
        # (on SQLite) the shared StaticPool connection another concurrent
        # branch is mid-operation on. Reusing it makes create_approval_request's
        # flush land on a closed transaction ("This transaction is closed") or a
        # cross-loop connection ("MissingGreenlet"). The isolated helper gives
        # the gate a PRIVATE connection of its own (NullPool on SQLite; a fresh
        # pooled checkout on Lakebase), independent of _request_session — which
        # is exactly why the crew tool-approval path, which opens its own
        # session, never hit this. Backend-agnostic: reproduced on both.
        from src.db.session import get_isolated_db_session
        from src.services.flow_builder.exceptions import (
            FlowPausedForApprovalException,
        )
        from src.services.hitl.service import HITLService
        from src.services.hitl.webhook import HITLWebhookService

        logger.info("=" * 80)
        logger.info("🚦 HITL GATE REACHED: %s", gate_node_id)
        logger.info("Method: %s, listening to: %s", method_name, previous_method_name)
        # Keys only: the config names the allowed approvers.
        logger.info("Gate config keys: %s", sorted(gate_config))
        logger.info("=" * 80)

        gate_sequence = completed_sequence(self, previous_method_name, crew_sequence)
        job_value = callbacks.get("job_id") if callbacks else None
        flow_value = callbacks.get("flow_id") if callbacks else None
        logger.info("📋 From callbacks: job_id=%s, flow_id=%s", job_value, flow_value)
        if not job_value:
            logger.error("No job_id found in callbacks - cannot create HITL approval")
            raise ValueError("HITL gate requires job_id in callbacks")
        job_id = str(job_value)
        group_id = _group_id(group_context) if group_context else None
        if not group_id:
            logger.error(
                "No group_id found in group_context - cannot create HITL approval"
            )
            raise ValueError("HITL gate requires group_id in context")

        passed, handed_on = await _approved_pass_through(
            job_id, group_id, gate_node_id, previous_output
        )
        if passed:
            return handed_on

        # The approver sees everything the flow holds, including channels
        # written at runtime that `model_dump` alone does not return.
        state = getattr(self, "state", None)
        snapshot = state_snapshot(state) if state is not None else {}
        flow_uuid = _flow_uuid(self)

        async with get_isolated_db_session() as session:
            approval = await HITLService(session).create_approval_request(
                execution_id=job_id,
                flow_id=str(flow_value) if flow_value else "",
                gate_node_id=gate_node_id,
                crew_sequence=gate_sequence,
                gate_config=gate_config,
                group_id=group_id,
                previous_crew_name=previous_method_name,
                previous_crew_output=_previous_crew_output(previous_output),
                flow_state_snapshot=snapshot,
            )
            await session.commit()
            logger.info(
                "✅ Created HITL approval %s (execution %s, gate %s, expires %s)",
                approval.id,
                job_id,
                gate_node_id,
                approval.expires_at,
            )
            # The sender catches its own failures (it returns whether one
            # webhook was reached). It marks the approval webhook_sent: commit
            # that too, or closing the session rolls it back.
            await HITLWebhookService(session).send_gate_reached_notification(
                approval=approval, approval_url=f"/flows/approvals/{approval.id}"
            )
            await session.commit()

        logger.info("🛑 PAUSING FLOW FOR HUMAN APPROVAL")
        logger.info("=" * 80)
        raise FlowPausedForApprovalException(
            approval_id=approval.id,
            gate_node_id=gate_node_id,
            message=str(gate_config.get("message", "Approval required to proceed")),
            execution_id=job_id,
            crew_sequence=gate_sequence,
            flow_uuid=flow_uuid,
        )

    # On both the wrapper AND the wrapped function: ListenMethod.__get__ builds
    # the bound wrapper from _meth, which inherits __name__ from _meth.
    hitl_gate_method.__name__ = method_name
    hitl_gate_method.__qualname__ = method_name
    hitl_gate_method._meth.__name__ = method_name
    hitl_gate_method._meth.__qualname__ = method_name
    return hitl_gate_method
