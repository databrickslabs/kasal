"""
Execution Runner for CrewAI engine.

This module provides functionality for running CrewAI crews and handling
the execution lifecycle.
"""

import asyncio
import logging
import traceback
from dataclasses import dataclass, field
from typing import Any, Dict, List, Mapping, Optional

from sqlalchemy.ext.asyncio import AsyncSession

from src.models.execution_status import ExecutionStatus
from src.services.agent_builder.process_executor import process_crew_executor
from src.services.execution.finalization import (
    ExecutionOutcome,
    log_failed_result,
    persist_execution_outcome,
    settled_status,
)
from src.services.execution.run_records import RunRecordService
from src.services.execution.run_timeout import resolve_run_timeout
from src.utils.user_context import GroupContext

logger = logging.getLogger(__name__)


async def update_execution_status_with_retry(
    execution_id: str, status: str, message: str, result: Any = None
) -> bool:
    """
    Update execution status with retry mechanism.

    Args:
        execution_id: Execution ID
        status: Status string
        message: Status message
        result: Optional execution result

    Returns:
        True if this status was written. False if it was not written, including
        when a settled status already holds the row (see ``settled_status``).
    """
    outcome = await persist_execution_outcome(
        execution_id, ExecutionOutcome(status, message, result), retry_delay=1.0
    )
    return outcome.persisted and not outcome.superseded


async def _record_final_status(
    execution_id: str, status: str, message: str, result: object
) -> tuple[str, bool, bool]:
    """Write a run's final status. Returns (outcome, written_here, recorded).

    A settled status that already holds the row is the run's outcome: the crew
    finished and recorded it before this task was cancelled. Nothing is written
    then, and the status is recorded but was not written by this process.
    """
    if await update_execution_status_with_retry(execution_id, status, message, result):
        logger.info(
            "[run_crew_in_process] Successfully updated status for %s to %s",
            execution_id,
            status,
        )
        return status, True, True
    settled = await settled_status(execution_id)
    if settled:
        logger.info(
            "[run_crew_in_process] %s already settled at %s; %s was not written",
            execution_id,
            settled,
            status,
        )
        return settled, False, True
    logger.error(
        "[run_crew_in_process] Failed to update status for %s to %s",
        execution_id,
        status,
    )
    return status, False, False


#: Run-config inputs that steer the engine and must never reach crew.kickoff.
#: 'planning' / 'planning_llm' are LEGACY-ONLY: Kasal no longer models planning,
#: but saved/scheduled payloads from before its removal can still carry the keys,
#: and they must stay filtered so they never leak into kickoff inputs and become
#: template variables.
_SYSTEM_INPUTS = frozenset(
    {
        "tools",
        "planning_llm",
        "reasoning_llm",
        "reasoning_config",
        "execution_effort",
        "resolved_effort",
        "process",
        "max_rpm",
        "planning",
        "reasoning",
    }
)


@dataclass
class _CrewRun:
    """A crew run as the parent sees it, filled in as each step learns more.

    Mutable on purpose: a cancel or error part-way through keeps whatever an
    earlier step already set (a completed run's result survives a cancel during
    surface composition), exactly as the persisted outcome always has.
    """

    execution_id: str
    config: Dict[str, object]
    group_context: Optional[GroupContext]
    inputs: Dict[str, object] = field(default_factory=dict)
    status: str = ExecutionStatus.FAILED.value
    message: str = "An unexpected error occurred during crew execution."
    result: object = None


async def _ensure_running(execution_id: str) -> None:
    """Mark the run RUNNING.

    API-created records are born RUNNING, so this is a no-op there;
    scheduler-created records start "pending" and need the transition
    (only_if_changed skips the redundant write in the former case).
    """
    from src.services.execution.status import ExecutionStatusService

    await ExecutionStatusService.update_status(
        job_id=execution_id,
        status=ExecutionStatus.RUNNING.value,
        message="CrewAI execution is running in isolated process",
        only_if_changed=True,
    )
    logger.info(
        "[run_crew_in_process] Ensured RUNNING status for process execution %s",
        execution_id,
    )


def _user_inputs(config: Mapping[str, object]) -> Dict[str, object]:
    """The inputs a user supplied, without the engine's system inputs.

    Raises:
        TypeError: ``inputs`` is present but not a mapping (the run fails, as it
            always has; this only names the problem).
    """
    if not config or "inputs" not in config:
        return {}
    all_inputs = config.get("inputs", {})
    logger.info("All inputs received for process execution: %s", all_inputs)
    if not isinstance(all_inputs, Mapping):
        raise TypeError(
            f"run inputs must be a mapping, not {type(all_inputs).__name__}"
        )
    user_inputs = {k: v for k, v in all_inputs.items() if k not in _SYSTEM_INPUTS}
    if user_inputs:
        logger.info("Passing user inputs to process execution: %s", user_inputs)
    else:
        logger.info("No user inputs found after filtering system inputs")
    return user_inputs


def _scan_inputs(user_inputs: Mapping[str, object], execution_id: str) -> None:
    """SECURITY: scan user inputs for prompt injection (log-only, non-blocking)."""
    try:
        from src.services.security.scanner_pipeline import security_scanner

        for input_key, input_val in user_inputs.items():
            if isinstance(input_val, str):
                security_scanner.scan(
                    input_val, context=f"user_input:{input_key}:{execution_id}"
                )
    except Exception as _pi_err:
        logger.warning("[SECURITY] Prompt injection scan failed: %s", _pi_err)


def _prepare_config(
    config: Dict[str, object],
    user_token: Optional[str],
    group_context: Optional[GroupContext],
) -> None:
    """Put what the subprocess authenticates with into ``config``."""
    # CRITICAL: the user token is how tools in the subprocess authenticate OBO.
    if user_token:
        config["user_token"] = user_token
        logger.info(
            "[run_crew_in_process] Added user_token to crew_config for OBO authentication"
        )
    else:
        logger.info(
            "[run_crew_in_process] No user_token - subprocess will use the SPN, or a PAT when no SPN is configured"
        )

    # CRITICAL: without the group id, get_auth_context() cannot ask
    # ApiKeysService for the group's PAT.
    group_id = getattr(group_context, "primary_group_id", None)
    if group_id and not config.get("group_id"):
        config["group_id"] = group_id
        logger.info("[run_crew_in_process] Added group_id to crew_config: %s", group_id)


async def _compose_surface(run: _CrewRun) -> None:
    """Compose an A2UI surface from the crew's answer.

    It uses the SAME shared composer the light-agent path and the exported app
    use, replacing the retired ui_emission prompt-injection, so every channel
    renders through ONE implementation. Gated by the workspace UIConfigurator;
    the result is unchanged when no rich surface applies.
    """
    try:
        from src.services.a2ui.runner import SurfaceScope, wrap_result_with_surface

        run.result = await wrap_result_with_surface(
            run.result,
            config=run.config,
            inputs=run.inputs,
            # This runs in the PARENT, after the subprocess that owned the OTel
            # bridge exited, so composition can only be filed under this run by
            # naming it explicitly.
            scope=SurfaceScope.for_run(run.group_context, run.execution_id),
        )
    except Exception as a2ui_err:  # noqa: BLE001 — never break a finished run
        logger.debug(
            "[a2ui] crew surface skipped for %s: %s", run.execution_id, a2ui_err
        )


async def _on_completed(run: _CrewRun, value: object, warnings: List[str]) -> None:
    run.status = ExecutionStatus.COMPLETED.value
    run.result = value
    await _compose_surface(run)

    # Surface MCP warnings in the execution message so they appear in the UI.
    if warnings:
        run.message = "CrewAI execution completed with warnings: " + "; ".join(warnings)
        logger.warning(
            "Process execution completed with MCP warnings for %s: %s",
            run.execution_id,
            warnings,
        )
    else:
        run.message = "CrewAI execution completed successfully"
        logger.info("Process execution completed for %s", run.execution_id)


async def _on_failed(run: _CrewRun, error: str, result: Mapping[str, object]) -> None:
    run.status = ExecutionStatus.FAILED.value
    run.message = error
    # At ERROR with the traceback, unless the run is already COMPLETED.
    await log_failed_result(run.execution_id, result, logger)


async def _read_result(run: _CrewRun, result: object) -> None:
    """Record what the subprocess reported."""
    if not isinstance(result, dict):
        logger.error(
            "Process executor returned non-dict result: %s - %s", type(result), result
        )
        error = f"Invalid result type: {type(result)}"
        await _on_failed(run, error, {"status": "FAILED", "error": error})
        return

    status = result.get("status")
    if status == "COMPLETED":
        await _on_completed(run, result.get("result"), result.get("warnings", []))
    elif status == "STOPPED":
        run.status = ExecutionStatus.STOPPED.value
        run.message = "CrewAI execution was stopped by user"
        logger.info("Process execution stopped for %s", run.execution_id)
    elif status == "TIMEOUT":
        run.status = ExecutionStatus.FAILED.value
        run.message = result.get("error", "Execution timed out")
        logger.error("Process execution timed out for %s", run.execution_id)
    else:
        await _on_failed(run, result.get("error", "Process execution failed"), result)


async def _execute(run: _CrewRun, user_token: Optional[str]) -> None:
    run.inputs = _user_inputs(run.config)
    _scan_inputs(run.inputs, run.execution_id)
    logger.info(
        "[run_crew_in_process] Starting process-based execution for %s",
        run.execution_id,
    )
    _prepare_config(run.config, user_token, run.group_context)
    result = await process_crew_executor.run_crew_isolated(
        execution_id=run.execution_id,
        crew_config=run.config,
        group_context=run.group_context,  # MANDATORY for tenant isolation
        inputs=run.inputs,
        timeout=resolve_run_timeout(run.config.get("run_timeout_seconds")),
    )
    logger.info(
        "[run_crew_in_process] Process executor returned result for %s",
        run.execution_id,
    )
    await _read_result(run, result)


async def _on_cancelled(run: _CrewRun) -> None:
    """Shutdown teardown cancels every task still in flight, including one whose
    crew already settled. Nothing is left to stop then."""
    run.status = ExecutionStatus.CANCELLED.value
    run.message = "CrewAI execution was cancelled"
    if await settled_status(run.execution_id):
        logger.info(
            "[run_crew_in_process] %s already settled before its task was cancelled; not terminating it",
            run.execution_id,
        )
        return
    logger.warning("Process execution CANCELLED for %s", run.execution_id)
    await process_crew_executor.terminate_execution(run.execution_id)


def _recover_status_after_cancel(execution_id: str, status: str, message: str) -> None:
    """Write the final status from a thread with its own event loop.

    For a task that was cancelled during cleanup, a RUNNING row would otherwise
    stay RUNNING forever.
    """
    import concurrent.futures

    # _smart, not _with_fresh_engine: executionhistory lives in Lakebase when it
    # is enabled, and _with_fresh_engine is pinned to the local engine — so this
    # recovery read would look in the wrong DB, find no RUNNING row, and silently
    # skip the fix.
    from src.db.loop_operations import execute_db_operation_smart
    from src.services.execution.status import ExecutionStatusService

    async def _recovery() -> None:
        async def _op(session: AsyncSession) -> None:
            rec = await RunRecordService(session).get_run_by_job_id(execution_id)
            if rec and rec.status and rec.status.upper() == "RUNNING":
                await ExecutionStatusService.update_status(
                    job_id=execution_id,
                    status=status,
                    message=message + " (task-cancel recovery)",
                )

        await execute_db_operation_smart(_op)

    def _run_recovery() -> None:
        asyncio.run(_recovery())

    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as ex:
        ex.submit(_run_recovery).result(timeout=30)


async def _finish(run: _CrewRun, running_jobs: Dict) -> bool:
    """Drop the running-jobs entry and write the final status. Returns whether
    a status was recorded."""
    recorded = False
    try:
        if run.execution_id in running_jobs:
            del running_jobs[run.execution_id]
            logger.info("Removed job %s from running jobs list.", run.execution_id)

        logger.info(
            "[run_crew_in_process] About to update final status for %s:",
            run.execution_id,
        )
        logger.info("  - final_status: %s", run.status)
        logger.info("  - final_message: %s", run.message)
        logger.info("  - has final_result: %s", run.result is not None)

        run.status, written_here, recorded = await _record_final_status(
            run.execution_id, run.status, run.message, run.result
        )

        # Distil this crew into a reusable recipe, now that the row it will be
        # mined FROM says COMPLETED. Triggering any earlier — when the subprocess
        # is joined, say — races this write: mining only reads runs whose status
        # is COMPLETED, so it would skip the very run that triggered it and pick
        # it up only when the NEXT run finished, which leaves the newest run
        # permanently unmined. Fire-and-forget.
        if written_here and run.status == ExecutionStatus.COMPLETED.value:
            from src.services.recipes.mining import schedule_mining_after_run

            schedule_mining_after_run(run.execution_id)
        return recorded

    except BaseException as cleanup_error:
        # Catch BaseException (not just Exception) so CancelledError is also
        # caught. If the asyncio task is cancelled, the DB write would otherwise
        # be skipped silently, leaving the status stuck at RUNNING.
        logger.error(
            "Error during cleanup for process execution %s: %s",
            run.execution_id,
            str(cleanup_error),
        )
        logger.error("Cleanup error traceback: %s", traceback.format_exc())
        if isinstance(cleanup_error, asyncio.CancelledError):
            # Cannot await in a cancelled asyncio task.
            try:
                _recover_status_after_cancel(run.execution_id, run.status, run.message)
            except Exception as rec_err:
                logger.error(
                    "[run_crew_in_process] CancelledError recovery also failed: %s",
                    rec_err,
                )
            raise  # re-raise CancelledError so the task is properly marked cancelled
        # A failure after the write (scheduling the mining, say) does not undo it.
        return recorded


async def run_crew_in_process(
    execution_id: str,
    config: Dict[str, Any],
    running_jobs: Dict,
    group_context: Optional[GroupContext] = None,
    user_token: Optional[str] = None,
) -> ExecutionOutcome:
    """
    Run a crew in an isolated process that can be truly terminated.

    This function uses ProcessCrewExecutor to run the crew in a separate process,
    which allows for true termination (unlike threads which can't be force-stopped).

    Args:
        execution_id: Execution ID
        config: Complete execution configuration (must be serializable)
        running_jobs: Dictionary tracking running jobs
        group_context: Group context for logging isolation
        user_token: User access token for OAuth authentication
    """
    logger.info("[run_crew_in_process] Starting for execution %s", execution_id)
    await _ensure_running(execution_id)

    run = _CrewRun(execution_id, config, group_context)
    recorded = False
    try:
        await _execute(run, user_token)
    except asyncio.CancelledError:
        await _on_cancelled(run)
    except Exception as e:
        run.status = ExecutionStatus.FAILED.value
        run.message = f"CrewAI process execution failed: {str(e)}"
        logger.error("Error in process execution %s: %s", execution_id, str(e))
        logger.error("Stack trace: %s", traceback.format_exc())
    finally:
        recorded = await _finish(run, running_jobs)

    return ExecutionOutcome(run.status, run.message, run.result, recorded)
