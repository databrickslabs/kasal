"""Stop a run: flag it, terminate whatever is running it, and record the outcome.

``ExecutionService.stop_execution`` used to be one 260-line method that tried each
kind of executor in turn: the flow subprocess, the crew subprocess, the thread
executor and the engine. Each attempt is best-effort, and a failure to reach one
must not stop the next, so each attempt keeps its own handler. The order of the
attempts, the status written before and after, and the in-memory cleanup are the
same as before.

The in-memory registry is passed in rather than read from the class, so the
facade's ``self.executions`` is the one this module signals and cleans.
"""

import asyncio
import logging
from typing import Dict, Optional

from sqlalchemy.ext.asyncio import AsyncSession

from src.core.logger import LoggerManager
from src.services.execution.run_records import RunRegistryEntry

crew_logger = LoggerManager.get_instance().crew
logger = logging.getLogger(__name__)


async def stop_run(
    registry: Dict[str, RunRegistryEntry],
    execution_id: str,
    stop_type: str,
    reason: Optional[str],
    requested_by: Optional[str],
    preserve_partial_results: bool,
    db: Optional[AsyncSession],
) -> Dict[str, object]:
    """Stop one run and return the stop report the API answers with."""
    from src.models.execution_status import ExecutionStatus
    from src.repositories.execution_history_repository import (
        ExecutionHistoryRepository,
    )

    crew_logger.info("[STOP] ========== STOP EXECUTION CALLED ==========")
    crew_logger.info(
        "[STOP] execution_id: %s, stop_type: %s, reason: %s",
        execution_id,
        stop_type,
        reason,
    )

    try:
        partial_results = await _mark_stopping(
            db, execution_id, reason, requested_by, preserve_partial_results
        )
        _signal_registered_run(registry, execution_id, stop_type)

        flow_terminated = await _terminate_flow_process(execution_id, stop_type)
        process_terminated = await _terminate_crew_process(execution_id)
        # If neither subprocess owns the run, try the thread-based executor.
        if not flow_terminated and not process_terminated:
            await _stop_thread_run(registry, execution_id, stop_type)

        await _cancel_engine_run(execution_id)

        # Remove from active executions to stop tracking it
        if execution_id in registry:
            del registry[execution_id]
            crew_logger.info("Removed %s from active executions tracking", execution_id)

        # Log that we've attempted to stop the execution threads
        crew_logger.info(
            "Execution %s stop initiated. ThreadManager attempted to stop related "
            "threads. Note: CrewAI does not natively support cancellation, but "
            "threads have been targeted for termination.",
            execution_id,
        )

        # Final update to mark as STOPPED
        if db:
            await ExecutionHistoryRepository(db).mark_stopped(
                execution_id,
                partial_results if preserve_partial_results else None,
            )
            await db.commit()

        return {
            "execution_id": execution_id,
            "status": ExecutionStatus.STOPPED.value,
            "message": f"Execution {stop_type} stopped successfully",
            "partial_results": partial_results,
        }

    except Exception as e:
        crew_logger.exception("Error stopping execution %s: %s", execution_id, e)
        await _record_stop_failure(db, execution_id, e)
        raise Exception(f"Failed to stop execution: {str(e)}") from e


async def _mark_stopping(
    db: Optional[AsyncSession],
    execution_id: str,
    reason: Optional[str],
    requested_by: Optional[str],
    preserve_partial_results: bool,
) -> Optional[object]:
    """Set STOPPING and the stop flag; return the run's partial result to keep."""
    if not db:
        return None
    from src.repositories.execution_history_repository import (
        ExecutionHistoryRepository,
    )

    history_repo = ExecutionHistoryRepository(db)

    # First set the is_stopping flag and status to STOPPING
    await history_repo.mark_stopping(execution_id, reason, requested_by)
    await db.commit()

    # Get current execution state for partial results
    execution = await history_repo.get_execution_by_job_id(execution_id)
    if preserve_partial_results and execution:
        result: object = execution.result
        return result
    return None


def _signal_registered_run(
    registry: Dict[str, RunRegistryEntry], execution_id: str, stop_type: str
) -> None:
    """Tell an in-process run to stop: cancel its task (force) or flag it (graceful)."""
    if execution_id not in registry:
        return
    execution_info = registry[execution_id]

    # For force stop, cancel the asyncio task if it exists
    if stop_type == "force" and "task" in execution_info:
        task = execution_info["task"]
        if not task.done():
            task.cancel()
            crew_logger.info("Force cancelled task for execution %s", execution_id)

    # For graceful stop, set a flag that the execution should check
    if stop_type == "graceful":
        execution_info["stop_requested"] = True
        crew_logger.info("Graceful stop requested for execution %s", execution_id)


async def _terminate_flow_process(execution_id: str, stop_type: str) -> bool:
    """Stop a flow subprocess; failing that, this server's own owned processes."""
    crew_logger.info(
        "[STOP] Attempting to stop execution %s via ProcessFlowExecutor", execution_id
    )
    flow_terminated = False
    try:
        from src.services.flow_builder.process_executor import (
            process_flow_executor,
        )

        # Try to terminate the flow process
        flow_terminated = await process_flow_executor.terminate_execution(
            execution_id, graceful=(stop_type == "graceful")
        )
        if flow_terminated:
            crew_logger.info(
                "[STOP] Successfully terminated flow process for execution %s",
                execution_id,
            )
        else:
            crew_logger.info(
                "[STOP] Execution %s not found in ProcessFlowExecutor tracking - "
                "checking this server's own subprocesses",
                execution_id,
            )
            flow_terminated = await _terminate_owned(execution_id, stop_type)

    except Exception as flow_error:
        crew_logger.info(
            "[STOP] Could not stop via ProcessFlowExecutor: %s",
            flow_error,
            exc_info=True,
        )
    return flow_terminated


async def _terminate_owned(execution_id: str, stop_type: str) -> bool:
    """Only this server's descendants whose KASAL_EXECUTION_ID equals the id exactly.

    An empty id matches nothing. Never a command-line substring: an empty id is in
    every command line.
    """
    from src.services.execution.process_tree import terminate_owned_processes

    killed_count = await asyncio.to_thread(
        terminate_owned_processes,
        execution_id,
        graceful=(stop_type == "graceful"),
    )
    if killed_count > 0:
        crew_logger.info(
            "[STOP] Terminated %d owned processes for %s", killed_count, execution_id
        )
        return True
    crew_logger.info("[STOP] No owned processes found for %s", execution_id)
    return False


async def _terminate_crew_process(execution_id: str) -> bool:
    """Stop an Agent Builder crew subprocess, if this server holds one."""
    crew_logger.info(
        "[STOP] Attempting to stop execution %s via ProcessCrewExecutor", execution_id
    )
    process_terminated = False
    try:
        from src.services.agent_builder.process_executor import (
            process_crew_executor,
        )

        # Try to terminate the process
        process_terminated = await process_crew_executor.terminate_execution(
            execution_id
        )
        if process_terminated:
            crew_logger.info(
                "[STOP] Successfully terminated crew process for execution %s",
                execution_id,
            )
        else:
            crew_logger.info(
                "[STOP] Execution %s not found in ProcessCrewExecutor (may be "
                "thread-based)",
                execution_id,
            )

    except Exception as process_error:
        crew_logger.info(
            "[STOP] Could not stop via ProcessCrewExecutor: %s",
            process_error,
            exc_info=True,
        )
    return process_terminated


async def _stop_thread_run(
    registry: Dict[str, RunRegistryEntry], execution_id: str, stop_type: str
) -> None:
    """Thread-based runs: request a cooperative stop and, if forced, cancel the task."""
    try:
        from src.core.execution_stop import request_stop as request_cooperative_stop
        from src.services.execution.thread_executor import crew_executor

        # Chat light agents register a cooperative stop event but are unknown to
        # the thread executor — set the event either way so the transport round
        # loop ends the run mid-flight.
        cooperative = request_cooperative_stop(execution_id)
        # Request cooperative stop through the executor
        stop_requested = crew_executor.request_stop(execution_id) or cooperative
        if not stop_requested:
            crew_logger.warning("Execution %s not found in CrewExecutor", execution_id)
            return
        crew_logger.info(
            "Stop requested for execution %s via CrewExecutor", execution_id
        )
        if stop_type == "force":
            await _cancel_registered_task(registry, execution_id)

    except Exception as executor_error:
        crew_logger.warning(
            "Could not stop via CrewExecutor: %s", executor_error, exc_info=True
        )


async def _cancel_registered_task(
    registry: Dict[str, RunRegistryEntry], execution_id: str
) -> None:
    """Cancel a forced run's asyncio task and give it two seconds to unwind."""
    if execution_id not in registry or "task" not in registry[execution_id]:
        return
    task = registry[execution_id]["task"]
    if task.done():
        return
    task.cancel()
    crew_logger.info("Force cancelled asyncio task for execution %s", execution_id)

    # Wait briefly for cancellation
    try:
        await asyncio.wait_for(asyncio.shield(task), timeout=2.0)
    except (asyncio.CancelledError, asyncio.TimeoutError):
        crew_logger.info("Task cancellation completed for %s", execution_id)


async def _cancel_engine_run(execution_id: str) -> None:
    """Also cancel through the engine service; either path may already have stopped it."""
    try:
        from src.services.execution.engine_service import KasalEngineService

        crew_service = KasalEngineService()
        cancelled = await crew_service.cancel_execution(execution_id)
        if cancelled:
            crew_logger.info(
                "Successfully cancelled execution %s via KasalEngineService",
                execution_id,
            )
    except Exception as cancel_error:
        crew_logger.warning(
            "Could not cancel via KasalEngineService: %s", cancel_error, exc_info=True
        )


async def _record_stop_failure(
    db: Optional[AsyncSession], execution_id: str, error: Exception
) -> None:
    """Best effort: note on the row that the stop did not go through."""
    if not db:
        return
    from src.repositories.execution_history_repository import (
        ExecutionHistoryRepository,
    )

    try:
        await ExecutionHistoryRepository(db).mark_stop_failed(
            execution_id, f"Failed to stop: {str(error)}"
        )
        await db.commit()
    except Exception as mark_err:
        logger.warning("Could not record stop failure: %s", mark_err, exc_info=True)
