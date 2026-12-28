"""What the flow subprocess hands back to its parent.

``FlowRunnerService.run_flow`` returns its outcome rather than raising it: a
dict with the run's ``result`` inside, a failure envelope, or a HITL pause.
``child_result`` reads it the same way the early announcement does (through
``run_outcome``), so the dict the parent stores and the status the UI heard
cannot disagree.
"""

import logging
import os

from src.services.execution.child_run import RunResult, collect_mcp_warnings
from src.services.flow_builder.completion_payload import is_paused_for_approval
from src.services.flow_builder.run_outcome import failure_message, is_failed

LABEL = "[FLOW_SUBPROCESS]"

#: Stored as the answer when the flow returned nothing.
NO_RESULT = "Flow execution completed (no result returned)"


def flow_output(result: object, log: logging.Logger) -> object:
    """The answer inside a flow's return value: its raw text where it has one."""
    if not result:
        return NO_RESULT
    log.info("%s Processing result of type: %s", LABEL, type(result))
    if isinstance(result, dict):
        # A dict without "result" is a status or an error; it is kept whole.
        return _inner_output(result["result"], log) if "result" in result else result
    raw = getattr(result, "raw", None)
    if raw:
        log.info("%s Extracted raw from result, length: %d", LABEL, len(str(raw)))
        return raw
    return str(result)


def _inner_output(inner: object, log: logging.Logger) -> object:
    raw = getattr(inner, "raw", None)
    if raw:
        log.info("%s Extracted raw from inner result, length: %d", LABEL, len(str(raw)))
        return raw
    if isinstance(inner, dict):
        return inner["content"] if "content" in inner else inner
    if isinstance(inner, str):
        return inner
    return str(inner) if inner else None


def child_result(execution_id: str, result: object, log: logging.Logger) -> RunResult:
    """The dict the parent receives for a flow that ran: paused, failed or done."""
    failed = is_failed(result)
    error = failure_message(result) if failed else None
    if failed:
        log.error("%s Flow execution failed: %s", LABEL, error)
    else:
        log.info("%s Flow completed successfully", LABEL)

    output = flow_output(result, log)
    log.info("%s Final processed result type: %s", LABEL, type(output))
    if isinstance(result, dict):
        log.info(
            "%s Result keys: %s, hitl_paused=%s, paused_for_approval=%s",
            LABEL,
            list(result),
            result.get("hitl_paused"),
            result.get("paused_for_approval"),
        )
        if is_paused_for_approval(result):
            return _paused(execution_id, result, log)

    returned: RunResult = {
        "execution_id": execution_id,
        "result": output,
        "process_id": os.getpid(),
    }
    if failed:
        returned.update(status="FAILED", error=error)
        log.info("%s Returning FAILED status due to flow error: %s", LABEL, error)
    else:
        returned.update(status="COMPLETED", warnings=collect_mcp_warnings(log, LABEL))
    # The flow's persisted state id, for checkpoint and resume.
    if isinstance(result, dict) and result.get("flow_uuid"):
        returned["flow_uuid"] = result["flow_uuid"]
        log.info(
            "%s Including flow_uuid for checkpoint: %s", LABEL, result["flow_uuid"]
        )
    return returned


def _paused(
    execution_id: str, result: dict[str, object], log: logging.Logger
) -> RunResult:
    """A flow stopped at a HITL gate: the full result goes through to the parent."""
    log.info("%s Flow paused for HITL approval", LABEL)
    return {
        "status": "WAITING_FOR_APPROVAL",
        "execution_id": execution_id,
        "result": result,
        "hitl_paused": True,
        "paused_for_approval": True,
        "approval_id": result.get("approval_id"),
        "gate_node_id": result.get("gate_node_id"),
        "message": result.get("message"),
        "crew_sequence": result.get("crew_sequence"),
        "flow_uuid": result.get("flow_uuid"),
        "process_id": os.getpid(),
    }
