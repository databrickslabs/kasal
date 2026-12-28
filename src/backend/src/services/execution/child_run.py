"""The steps both run subprocesses share, between bootstrap and teardown.

A crew run (``agent_builder/process_executor.run_crew_in_process``) and a flow
run (``flow_builder/process_executor.run_flow_in_process``) each spawn one
interpreter per execution. ``subprocess_bootstrap`` is what that interpreter
does first; this module is what both do around the run itself: read the
payload, answer a stop signal, start the logs writer, announce the outcome
early, drain memory, and leave nothing behind when the process ends.

Nothing here catches what it cannot name. A step that can only fail in ways
the run cannot recover from is left to raise, and the entry point turns that
into a FAILED result, which is where a run's failure belongs.

Imports of the run's subsystems stay inside the functions, as they do in both
entry points: the child imports them only when it reaches the step, and the
unit tests drive these steps with stand-ins for them.
"""

import asyncio
import contextlib
import io
import json
import logging
import os
import signal
import sys
import traceback
from types import FrameType
from typing import NotRequired, Optional, TextIO, TypedDict

#: What a run subprocess hands back to its parent.
RunResult = dict[str, object]

#: Seconds a stopped child gets to exit before it is killed.
STOP_GRACE_SECONDS = 1.0
#: Seconds the final teardown gives leftover children.
TEARDOWN_GRACE_SECONDS = 2.0
#: Seconds the in-flight memory writes get to land before the process ends.
MEMORY_FLUSH_SECONDS = 15.0


class InvalidRunPayload(ValueError):
    """The parent handed the child something that is not a run configuration."""


class Announcement(TypedDict):
    """Keyword arguments for ``ExecutionStatusService.update_status``."""

    status: str
    message: str
    result: NotRequired[object]


def read_run_payload(payload: object, *, name: str) -> dict[str, object]:
    """The run configuration as a dict, parsed from JSON when it came as text.

    Raises:
        InvalidRunPayload: the payload is None, unparseable or not a mapping.
    """
    if payload is None:
        raise InvalidRunPayload(f"{name} is None")
    if isinstance(payload, str):
        try:
            payload = json.loads(payload)
        except json.JSONDecodeError as error:
            raise InvalidRunPayload(f"Failed to parse {name} JSON: {error}") from error
    if not isinstance(payload, dict):
        raise InvalidRunPayload(
            f"{name} must be a dict, got {type(payload)} with value: "
            f"{repr(payload)[:100]}"
        )
    return payload


def failed_run(
    execution_id: str, error: str, *, with_traceback: bool = False
) -> RunResult:
    """The result a run subprocess returns when the run did not happen."""
    result: RunResult = {
        "status": "FAILED",
        "execution_id": execution_id,
        "error": error,
        "process_id": os.getpid(),
    }
    if with_traceback:
        result["traceback"] = traceback.format_exc()
    return result


def configure_engine_environment() -> None:
    """Keep the engine's own telemetry off and Kasal's trace pipeline on.

    CrewAI's cloud tracing, telemetry and verbose output stay off in a run
    subprocess. OTel stays ON: the parent sets OTEL_SDK_DISABLED to keep
    CrewAI's default telemetry quiet, and the child needs the SDK for Kasal's
    own trace pipeline and (optionally) MLflow. A dict literal, so the
    environment-secrets check reads every key.
    """
    os.environ.update(
        {
            "CREWAI_TRACING_ENABLED": "false",
            "CREWAI_TELEMETRY_OPT_OUT": "1",
            "CREWAI_ANALYTICS_OPT_OUT": "1",
            "CREWAI_CLOUD_TRACING": "false",
            "CREWAI_CLOUD_TRACING_ENABLED": "false",
            "CREWAI_VERBOSE": "false",
            "CREWAI_DISABLE_TELEMETRY": "true",
            "PYTHONUNBUFFERED": "0",
            "OTEL_SDK_DISABLED": "false",
        }
    )


def install_stop_signal_handlers() -> None:
    """On SIGTERM or SIGINT, stop this run's own children, then exit."""
    signal.signal(signal.SIGTERM, _stop_children_and_exit)
    signal.signal(signal.SIGINT, _stop_children_and_exit)


def _stop_children_and_exit(signum: int, frame: Optional[FrameType]) -> None:
    # No logging here: the handler can interrupt code that holds a logging lock.
    stop_child_processes(STOP_GRACE_SECONDS)
    sys.exit(1)


def stop_child_processes(grace: float) -> int:
    """Terminate this interpreter's descendants; kill what outlives ``grace``.

    A crew or flow can start processes of its own (an MCP stdio server, a tool's
    helper), and none of them may outlive the run. A child that has already
    gone, or that this process may not signal, is skipped. Returns how many
    descendants there were.
    """
    import psutil

    try:
        children = psutil.Process(os.getpid()).children(recursive=True)
    except psutil.Error:
        # A process table this interpreter may not read: nothing it can stop.
        return 0
    if not children:
        return 0
    for child in children:
        with contextlib.suppress(psutil.NoSuchProcess, psutil.AccessDenied):
            child.terminate()
    _, alive = psutil.wait_procs(children, timeout=grace)
    for child in alive:
        with contextlib.suppress(psutil.NoSuchProcess, psutil.AccessDenied):
            child.kill()
    return len(children)


async def start_log_writer(execution_id: str, log: logging.Logger, label: str) -> None:
    """Start the queued-logs writer on this run's loop.

    A writer that cannot start costs the run its stored logs, not the run, so
    the refusal asyncio raises (a ``RuntimeError``) is logged and the run goes on.
    """
    from src.services.execution.logs.writer_task import LogWriterTask

    try:
        await LogWriterTask.ensure_writer_started()
    except RuntimeError:
        log.error(
            "%s Log writer not started for %s", label, execution_id, exc_info=True
        )
        return
    log.info("%s Log writer started for %s", label, execution_id)


async def announce_early(
    execution_id: str, announcement: Announcement, log: logging.Logger, label: str
) -> None:
    """Write the run's terminal status before teardown, not after it.

    The parent writes the final status once this process exits, and teardown
    (MLflow's flush, the OTel shutdown) sits between the run finishing and
    that write. Announcing here lets the UI hear straight away: the status
    write relays over the event pipe and the parent broadcasts it on SSE. The
    parent still finalises afterwards, so a failed announcement costs only the
    early news.
    """
    from src.services.execution.status import ExecutionStatusService

    announced = await ExecutionStatusService.update_status(
        job_id=execution_id, **announcement
    )
    if announced:
        log.info(
            "%s Announced %s for %s ahead of teardown",
            label,
            announcement["status"],
            execution_id,
        )
    else:
        log.warning(
            "%s Early completion announcement failed for %s "
            "(the parent still finalises)",
            label,
            execution_id,
        )


async def drain_run_memory(
    log: logging.Logger, label: str, memory: object = None
) -> None:
    """Let in-flight memory writes land, then run end-of-run maintenance.

    Memory saves are fire-and-forget and would otherwise die with the
    interpreter, losing both the stored memory and its trace span. Maintenance
    (bounded, LLM-free dedupe) runs over every memory the run registered: a
    flow's crews register theirs as they are built, and a crew run passes its
    own ``memory`` here. Both helpers are best-effort and never raise.
    """
    from src.services.memory.maintenance.passes import (
        register_memory_for_maintenance,
        run_registered_memory_maintenance,
    )
    from src.services.memory.run.persist import flush_memory_writes

    register_memory_for_maintenance(memory)
    still_pending = await asyncio.to_thread(flush_memory_writes, MEMORY_FLUSH_SECONDS)
    if still_pending:
        log.warning(
            "%s %d memory write(s) did not finish within the flush window",
            label,
            still_pending,
        )
    stats = await asyncio.to_thread(run_registered_memory_maintenance)
    if stats.get("deleted"):
        log.info(
            "%s Memory consolidation removed %d duplicate(s)", label, stats["deleted"]
        )


def collect_mcp_warnings(log: logging.Logger, label: str) -> list[str]:
    """The MCP warnings this run collected, logged, for the trace and the UI."""
    from src.services.tools.mcp_integration import MCPIntegration

    warnings = MCPIntegration.get_warnings()
    if warnings:
        log.warning("%s [MCP_WARNINGS] %s", label, "; ".join(warnings))
    return warnings


def close_child_process(
    captured: io.StringIO,
    original_stdout: TextIO,
    original_stderr: TextIO,
    log: logging.Logger,
) -> None:
    """The last thing a run subprocess does, whatever happened before.

    Relays what the run printed into its log, gives the process its own
    stdout and stderr back, disposes the database engines still open, and
    stops any process the run started.
    """
    from src.services.execution.subprocess_bootstrap import restore_stdout_stderr
    from src.services.mlflow.tracing import cleanup_async_db_connections

    for line in captured.getvalue().split("\n"):
        stripped = line.strip()
        if stripped:
            log.info("[STDOUT] %s", stripped)
    restore_stdout_stderr(original_stdout, original_stderr)
    cleanup_async_db_connections()
    stopped = stop_child_processes(TEARDOWN_GRACE_SECONDS)
    if stopped:
        log.info("Stopped %d child process(es) left by the run", stopped)
