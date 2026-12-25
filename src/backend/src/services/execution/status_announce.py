"""Who hears about a run's status change once it is committed.

``ExecutionStatusService.update_status`` (``status.py``) writes the row. A
``StatusChange`` tells everyone else: the browser over SSE (or, inside a run
subprocess, the parent over the event pipe, which broadcasts for it), external
subscribers through the EIL, and the trigger queue when a run reaches a terminal
lifecycle state. None of them may fail the write that caused them.

Logs go to the status service's logger, where they were before this split.
"""

import logging
from dataclasses import dataclass
from datetime import datetime

from src.core.sse_manager import SSEEvent, sse_manager
from src.models.execution_history import ExecutionHistory
from src.models.execution_status import ExecutionStatus

logger = logging.getLogger("src.services.execution.status")

#: Statuses whose write stamps ``completed_at`` (and whose SSE frame carries it).
COMPLETION_STAMPED = (
    ExecutionStatus.COMPLETED.value,
    ExecutionStatus.FAILED.value,
    ExecutionStatus.CANCELLED.value,
)

#: The standard event a run emits on its TRANSITION into each status.
_EMITTED_EVENT = {
    ExecutionStatus.COMPLETED.value: "completed",
    ExecutionStatus.FAILED.value: "failed",
}


@dataclass(frozen=True)
class StatusChange:
    """A run's new status and the result it carries, to be announced."""

    job_id: str
    status: str
    message: str
    result: object

    def event_data(self, updated_execution: ExecutionHistory) -> dict[str, object]:
        """The ``execution_update`` frame, without the result."""
        event_data: dict[str, object] = {
            "job_id": self.job_id,
            "status": self.status,
            "message": self.message,
            "updated_at": datetime.now().isoformat(),  # Use current timestamp since model has no updated_at
            "group_id": updated_execution.group_id,  # Include group_id for filtering
        }
        if self.status in COMPLETION_STAMPED:
            event_data["completed_at"] = (
                updated_execution.completed_at.isoformat()
                if updated_execution.completed_at
                else None
            )
        return event_data

    def relay_to_parent(self, event_data: dict[str, object], record_id: int) -> None:
        """Hand the frame to the parent process, which broadcasts it.

        The subprocess's own SSE manager has no clients, so a broadcast there
        reaches nobody; the frame goes over the event pipe hitl_request uses.
        Without it a tool-approval gate flipping the run back to RUNNING was
        announced to nobody, and the badge sat on "Awaiting Approval" forever
        wherever the client was not polling the job itself.

        ``result`` is deliberately NOT forwarded: terminal payloads can be large
        and the pipe drops frames when full. Clients fetch it over REST.
        """
        try:
            from src.services.execution import event_pipe

            writer = event_pipe._active_writer
            if writer is not None:
                writer._put(
                    {
                        "kind": "execution_update",
                        "_event_id": f"{self.job_id}_{self.status}_{record_id}",
                        **event_data,
                    }
                )
                logger.debug(
                    "[ExecutionStatusService] Relayed status %s for job_id: %s over the event pipe",
                    self.status,
                    self.job_id,
                )
            else:
                logger.debug(
                    "[ExecutionStatusService] No event-pipe writer in subprocess; "
                    "status %s for job_id %s not announced live",
                    self.status,
                    self.job_id,
                )
        except Exception as pipe_err:  # noqa: BLE001
            logger.warning(
                "[ExecutionStatusService] Failed to relay status over the event pipe: %s",
                pipe_err,
            )

    async def broadcast(
        self, event_data: dict[str, object], execution_record: ExecutionHistory
    ) -> None:
        """Broadcast the frame, with the result, to this job's SSE clients."""
        if self.result is not None:
            event_data["result"] = self.result
        event = SSEEvent(
            data=event_data,
            event="execution_update",
            id=f"{self.job_id}_{self.status}_{execution_record.id}",
        )
        await sse_manager.broadcast_to_job(
            self.job_id,
            event,
            group_id=getattr(execution_record, "group_id", None),
        )
        logger.debug(
            "[ExecutionStatusService] Broadcasted SSE event for job_id: %s", self.job_id
        )

    def notify_external(self) -> None:
        """Tell external subscribers, the same way and in the same place the
        SSE announcement tells the browser. Goes through the EIL rather than a
        protocol adapter, so this layer never learns that A2A or webhooks exist
        — and it is scheduled, not awaited: an unreachable webhook retried three
        times must not sit in the way of a crew's progress."""
        try:
            from src.services.external.notify import notify_state_change

            notify_state_change(self.job_id, self.status, self.result)
        except Exception as notify_error:  # noqa: BLE001
            logger.debug(
                "[ExecutionStatusService] external notify skipped: %s", notify_error
            )

    async def emit_on_transition(
        self, prior_status: str, updated_execution: ExecutionHistory
    ) -> None:
        """Event choreography: a run reaching a terminal lifecycle state may emit
        a standard event ("completed"/"failed") that triggers other crews/flows.
        Fire only on the TRANSITION into that state. Awaited (so it is reliable
        even in the crew subprocess, which exits soon after) but strictly
        non-fatal — a queue write must never fail the run's status update. See
        services/triggers/emit_service.py."""
        event_type = _EMITTED_EVENT.get(self.status)
        if not event_type or prior_status == self.status.upper():
            return
        try:
            from src.services.triggers import emit_for_completed_run

            # The chain envelope rides in the run's stored inputs (the trigger
            # consumer stamps correlation_id and trigger_hops there): threading
            # it through is what lets emit cap runaway chains and keep one
            # correlation id across hand-offs.
            run_inputs = getattr(updated_execution, "inputs", None)
            if not isinstance(run_inputs, dict):
                run_inputs = {}
            try:
                hops = int(run_inputs.get("trigger_hops") or 0)
            except (TypeError, ValueError):
                hops = 0

            await emit_for_completed_run(
                execution_type=updated_execution.execution_type,
                flow_id=updated_execution.flow_id,
                crew_id=updated_execution.crew_id,
                group_id=updated_execution.group_id,
                job_id=self.job_id,
                result=self.result,
                event_type=event_type,
                correlation_id=run_inputs.get("correlation_id"),
                hops=hops,
            )
        except Exception as emit_err:  # noqa: BLE001
            logger.warning(
                "[ExecutionStatusService] emit-on-completion skipped for job_id %s: %s",
                self.job_id,
                emit_err,
            )
