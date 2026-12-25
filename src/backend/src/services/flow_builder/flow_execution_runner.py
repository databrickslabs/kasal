"""Flow Execution Runner

This module provides functionality for running CrewAI flows and handling
the flow execution lifecycle, similar to execution_runner.py for crews.
"""

import asyncio
from dataclasses import dataclass
from typing import Any, Dict, List, Mapping, Optional

from src.core.logger import LoggerManager
from src.models.execution_status import ExecutionStatus
from src.services.execution.finalization import (
    ExecutionOutcome,
    persist_execution_outcome,
)
from src.services.execution.run_timeout import resolve_run_timeout
from src.services.flow_builder.cicd_artifacts import with_cicd_artifacts
from src.services.flow_builder.process_executor import process_flow_executor
from src.utils.user_context import GroupContext

# Use flow-specific logger
logger = LoggerManager.get_instance().flow

#: Statuses the child already persisted that a missing IPC result must not
#: overwrite with FAILED: a stop, an approval pause, or COMPLETED (a large result
#: can be lost in the queue after the child saved its success).
_PRESERVED_STATUSES = ("STOPPED", "STOPPING", "WAITING_FOR_APPROVAL", "COMPLETED")


async def update_execution_status_with_retry(
    execution_id: str,
    status: str,
    message: Optional[str] = None,
    result: Any = None,
    max_retries: int = 3,
    retry_delay: float = 0.5,
) -> bool:
    """
    Update execution status with retry logic.

    Args:
        execution_id: ID of the execution
        status: New status value
        message: Optional status message
        result: Optional result data to persist
        max_retries: Maximum number of retry attempts
        retry_delay: Delay between retries in seconds

    Returns:
        True if update successful, False otherwise
    """
    outcome = await persist_execution_outcome(
        execution_id,
        ExecutionOutcome(status, message, result),
        max_attempts=max_retries,
        retry_delay=retry_delay,
    )
    return outcome.persisted


@dataclass
class _FlowRun:
    """A flow run as the parent sees it, filled in as each step learns more.

    Mutable on purpose: a cancel or error part-way through keeps whatever an
    earlier step already set (a completed run's result survives a cancel during
    surface composition), exactly as the persisted outcome always has.
    """

    execution_id: str
    config: Dict[str, object]
    inputs: Dict[str, object]
    group_context: Optional[GroupContext]
    status: Optional[str] = None
    message: Optional[str] = None
    result: object = None


def _prepare_config(
    config: Dict[str, object],
    user_token: Optional[str],
    group_context: Optional[GroupContext],
) -> None:
    """Put what the subprocess authenticates with into ``config``."""
    # CRITICAL: the user token is how the subprocess authenticates OBO.
    if user_token:
        config["user_token"] = user_token
        logger.info(
            "[run_flow_in_process] Added user_token to flow_config for OBO authentication"
        )
    else:
        logger.info(
            "[run_flow_in_process] No user_token - subprocess will use the SPN, or a PAT when no SPN is configured"
        )

    # CRITICAL: the group id is what the PAT fallback is looked up under.
    group_id = getattr(group_context, "primary_group_id", None)
    if group_id and not config.get("group_id"):
        config["group_id"] = group_id
        logger.info("[run_flow_in_process] Added group_id to flow_config: %s", group_id)


def _paused_for_approval(result: Mapping[str, object]) -> bool:
    """The subprocess stopped at a HITL gate.

    Checked FIRST: a pause can also report status COMPLETED, because the flow
    method returns success when it pauses at the gate.
    """
    return bool(
        result.get("paused_for_approval")
        or result.get("hitl_paused")
        or result.get("status") == "WAITING_FOR_APPROVAL"
    )


async def _compose_surface(run: _FlowRun) -> None:
    """Compose an A2UI surface for the result, exactly as the crew path does.

    This was MISSING from the flow path entirely (`wrap_result_with_surface` had
    a single caller, in agent_builder), so a flow's answer reached the chat as
    raw text and rendered as nothing. The composer is shared on purpose: chat,
    Agent Builder, flows and the exported app all render through ONE
    implementation, and a second one here is how they would drift.

    Runs in the PARENT, after the subprocess has exited, so the composition must
    name the execution explicitly: the OTel bridge that would otherwise
    attribute it went with the child.
    """
    try:
        from src.services.a2ui.runner import SurfaceScope, wrap_result_with_surface

        run.result = await wrap_result_with_surface(
            run.result,
            config=run.config,
            inputs=run.inputs,
            scope=SurfaceScope.for_run(run.group_context, run.execution_id),
        )
    except Exception as a2ui_err:  # noqa: BLE001 — never break a finished run
        logger.debug(
            "[a2ui] flow surface skipped for %s: %s", run.execution_id, a2ui_err
        )


async def _on_completed(run: _FlowRun, value: object, warnings: List[str]) -> None:
    run.status = ExecutionStatus.COMPLETED.value
    run.result = value
    await _compose_surface(run)

    if warnings:
        run.message = "Flow execution completed with warnings: " + "; ".join(warnings)
        logger.warning(
            "Flow execution completed with MCP warnings for %s: %s",
            run.execution_id,
            warnings,
        )
    else:
        run.message = "Flow execution completed successfully"
    logger.info("Flow execution COMPLETED for %s", run.execution_id)

    # Every parallel crew's download, not just the last crew's (see cicd_artifacts).
    try:
        run.result = await with_cicd_artifacts(run.execution_id, run.result)
    except Exception as _ce:
        logger.warning("[CI/CD] Artifact injection failed: %s", _ce)


async def _on_failed(run: _FlowRun, error: Optional[str]) -> None:
    """Record FAILED, unless the run already holds a status that must win.

    This prevents overwriting a STOPPED (or paused, or child-saved COMPLETED)
    status with FAILED.
    """
    from src.services.execution.status import ExecutionStatusService

    execution_record = await ExecutionStatusService.get_status(run.execution_id)
    current_status = getattr(execution_record, "status", None)
    if current_status and current_status.upper() in _PRESERVED_STATUSES:
        logger.info(
            "Flow execution %s has status %s - preserving it",
            run.execution_id,
            current_status,
        )
        return
    run.status = ExecutionStatus.FAILED.value
    run.message = error
    logger.error("Flow execution failed for %s: %s", run.execution_id, run.message)


async def _execute(run: _FlowRun) -> None:
    """Run the flow in its subprocess and read what it reported."""
    logger.info(
        "[run_flow_in_process] Calling process_flow_executor.run_flow_isolated for %s",
        run.execution_id,
    )
    result = await process_flow_executor.run_flow_isolated(
        execution_id=run.execution_id,
        flow_config=run.config,
        group_context=run.group_context,
        inputs=run.inputs,
        timeout=resolve_run_timeout(run.config.get("run_timeout_seconds")),
    )
    logger.info(
        "[run_flow_in_process] Process executor returned result for %s",
        run.execution_id,
    )
    await _read_result(run, result)


async def _read_result(run: _FlowRun, result: Dict[str, Any]) -> None:
    """Record what the subprocess reported.

    The one place the child's untyped IPC dict is read; each step below gets
    the typed values it needs.
    """
    if _paused_for_approval(result):
        # The status was already set by flow_runner_service; leave it alone.
        logger.info("🚦 Flow execution %s paused for HITL approval", run.execution_id)
        logger.info("   Approval ID: %s", result.get("approval_id"))
        logger.info("   Gate: %s", result.get("gate_node_id"))
        run.status = None
        run.message = None
    elif result.get("status") == "COMPLETED":
        await _on_completed(run, result.get("result"), result.get("warnings", []))
    else:
        await _on_failed(run, result.get("error", "Process execution failed"))


async def _persist(run: _FlowRun) -> bool:
    """Write the run's final status; a None status means "keep the stored one"."""
    if not run.status:
        logger.info(
            "[run_flow_in_process] Skipping status update for %s - execution was stopped (preserving current status)",
            run.execution_id,
        )
        return False
    logger.info(
        "[run_flow_in_process] Updating status to %s for %s",
        run.status,
        run.execution_id,
    )
    try:
        persisted = await update_execution_status_with_retry(
            execution_id=run.execution_id,
            status=run.status,
            message=run.message,
            result=run.result,
        )
    except Exception as status_error:
        logger.error("[run_flow_in_process] Failed to update status: %s", status_error)
        return False
    if persisted:
        logger.info(
            "[run_flow_in_process] Successfully updated status to %s", run.status
        )
    return persisted


async def run_flow_in_process(
    execution_id: str,
    config: Dict[str, Any],
    running_jobs: Dict,
    group_context: Optional[GroupContext] = None,
    user_token: Optional[str] = None,
) -> ExecutionOutcome:
    """
    Run a flow in an isolated process that can be truly terminated.

    This function uses ProcessFlowExecutor to run the flow in a separate process,
    which allows for true termination (unlike threads which can't be force-stopped).

    Args:
        execution_id: Execution ID
        config: Complete execution configuration (must be serializable)
        running_jobs: Dictionary tracking running jobs
        group_context: Group context for logging isolation
        user_token: User access token for OAuth authentication
    """
    logger.info(
        "[run_flow_in_process] *** FUNCTION ENTERED *** execution_id: %s", execution_id
    )
    run = _FlowRun(execution_id, config, config.get("inputs", {}), group_context)
    persisted = False
    try:
        logger.info(
            "[run_flow_in_process] Preparing to run flow %s in process", execution_id
        )
        _prepare_config(config, user_token, group_context)
        await _execute(run)
    except asyncio.CancelledError:
        run.status = ExecutionStatus.CANCELLED.value
        run.message = "Flow execution was cancelled"
        logger.warning("Flow execution CANCELLED for %s", execution_id)
        await process_flow_executor.terminate_execution(execution_id)
    except Exception as e:
        run.status = ExecutionStatus.FAILED.value
        run.message = f"Flow execution error: {str(e)}"
        logger.error(
            "Flow execution EXCEPTION for %s: %s", execution_id, e, exc_info=True
        )
    finally:
        persisted = await _persist(run)
        _forget_running_job(running_jobs, execution_id)
        logger.info(
            "[run_flow_in_process] *** FUNCTION EXITING *** execution_id: %s, final_status: %s",
            execution_id,
            run.status,
        )

    return ExecutionOutcome(run.status, run.message, run.result, persisted)


def _forget_running_job(running_jobs: Dict, execution_id: str) -> None:
    """Drop this run's running-jobs entry, unless it is no longer this run's.

    A HITL approval relaunches the same id while the paused run is still
    finishing, and the relaunch registers its own task first; removing that
    entry would leave the resumed run unstoppable.
    """
    job_info = running_jobs.get(execution_id)
    if job_info is None:
        return
    task = job_info.get("task") if isinstance(job_info, dict) else None
    if (
        isinstance(task, asyncio.Task)
        and task is not asyncio.current_task()
        and not task.done()
    ):
        return
    running_jobs.pop(execution_id, None)
    logger.info("[run_flow_in_process] Removed %s from running_jobs", execution_id)


async def run_flow(
    execution_id: str,
    config: Dict[str, Any],
    running_jobs: Dict,
    group_context: Optional[GroupContext] = None,
    user_token: Optional[str] = None,
) -> None:
    """
    Run a flow execution (wrapper that delegates to process-based execution).

    Args:
        execution_id: Execution ID
        config: Flow configuration
        running_jobs: Dictionary tracking running jobs
        group_context: Group context for isolation
        user_token: User access token
    """
    logger.info("[run_flow] Starting flow execution %s", execution_id)

    # Always use process-based execution for flows
    await run_flow_in_process(
        execution_id=execution_id,
        config=config,
        running_jobs=running_jobs,
        group_context=group_context,
        user_token=user_token,
    )
