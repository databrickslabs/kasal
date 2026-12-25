"""Reads of runs: the run list and the status a poll or the API answers with.

``ExecutionService.list_executions``, ``get_execution_status`` and
``get_execution_status_detail`` used to be methods on the 1,900-line service. They
read ``execution_history`` and, as a fallback, the in-process registry. They are
plain functions here, taking the session and the registry they read, so the facade
keeps the public methods and the reads stay in one place.

The tenant filter is the caller's ``group_ids``, applied by the repository exactly
as before. Nothing in this module widens or narrows it.
"""

import logging
from typing import Dict, List, Optional

from sqlalchemy.ext.asyncio import AsyncSession

from src.core.logger import LoggerManager
from src.models.execution_history import ExecutionHistory
from src.services.execution.run_records import RunRegistryEntry
from src.services.execution.stored_inputs import mask_run_inputs

logger = logging.getLogger(__name__)
crew_logger = LoggerManager.get_instance().crew


async def list_runs(
    session: Optional[AsyncSession],
    registry: Dict[str, RunRegistryEntry],
    group_ids: Optional[List[str]] = None,
    user_email: Optional[str] = None,
    limit: int = 50,
    offset: int = 0,
    include_payload: bool = False,
) -> List[Dict[str, object]]:
    """
    List executions from both database and in-memory storage with group and user filtering.

    Args:
        group_ids: List of group IDs for filtering
        user_email: User email for user-level filtering
        limit: Maximum number of executions to return
        offset: Number of executions to skip
        include_payload: Also return each run's full ``result``, masked
            ``inputs`` and ``agents_yaml``/``tasks_yaml``. Off by default:
            list rows are summaries with a ``result_preview`` (see
            ``services/execution/listing.py``).

    Returns:
        List of execution data dictionaries
    """
    try:
        from src.repositories.execution_repository import ExecutionRepository
        from src.services.execution.listing import (
            full_row,
            summary_row,
            unpersisted_memory_rows,
        )

        if session:
            repo = ExecutionRepository(session)
            if include_payload:
                runs, _ = await repo.get_execution_history(
                    limit=limit,
                    offset=offset,
                    group_ids=group_ids,
                    user_email=user_email,
                )
                db_executions = [full_row(run, mask_run_inputs) for run in runs]
            else:
                rows = await repo.get_execution_summaries(
                    limit=limit,
                    offset=offset,
                    group_ids=group_ids,
                    user_email=user_email,
                )
                db_executions = [summary_row(row) for row in rows]
            logger.debug(
                "[list_executions] %d executions for group_ids=%s "
                "(include_payload=%s)",
                len(db_executions),
                group_ids,
                include_payload,
            )
        else:
            logger.error("[list_executions] No database session available")
            db_executions = []

        memory_executions = await unpersisted_memory_rows(
            session,
            registry,
            db_executions,
            group_ids,
            user_email,
            include_payload,
        )
        results = db_executions + memory_executions

        logger.debug(
            "Returning %d total executions (%d from DB, %d from memory)",
            len(results),
            len(db_executions),
            len(memory_executions),
        )
        return results

    except Exception as e:
        logger.exception("Database connection failed while listing executions: %s", e)

        # CRITICAL: Re-raise the exception so we can see what's happening
        raise


async def read_status(
    session: Optional[AsyncSession],
    registry: Dict[str, RunRegistryEntry],
    execution_id: str,
    group_ids: Optional[List[str]] = None,
) -> Optional[Dict[str, object]]:
    """
    Get the current status of an execution from the database with group filtering.

    Args:
        execution_id: String ID of the execution
        group_ids: List of group IDs for filtering

    Returns:
        Dictionary with execution status information or None if not found
    """
    try:
        # Use ExecutionHistoryRepository to get execution with group filtering
        from src.repositories.execution_history_repository import (
            ExecutionHistoryRepository,
        )

        # Create repository with session if available
        if session:
            repository = ExecutionHistoryRepository(session)
            # Slim scalar-only probe first: the vast majority of poll ticks
            # observe an in-flight run, where nobody needs the result blob —
            # the full row (result/inputs JSON) is fetched only once the
            # status is terminal.
            execution = await repository.get_execution_summary_by_job_id(
                execution_id, group_ids=group_ids
            )
        else:
            # Log error if no session available
            crew_logger.error(
                "No database session available for getting execution status"
            )
            return None

        if not execution:
            # DB miss — before declaring a 404, fall back to the in-memory
            # registry. A just-created run can be polled before its row is
            # committed (the parent INSERT now commits on a separate isolated
            # connection), and a still-running run whose row was lost can keep
            # being observed here while it lives in this process. Honour group
            # scoping so this never reveals a run from another workspace.
            in_memory = registry.get(execution_id)
            if in_memory and (not group_ids or in_memory.get("group_id") in group_ids):
                crew_logger.debug(
                    "Execution %s absent from DB; serving in-memory state (%s).",
                    execution_id,
                    in_memory.get("status"),
                )
                return {
                    "execution_id": execution_id,
                    "status": in_memory.get("status"),
                    "created_at": in_memory.get("created_at"),
                    "completed_at": None,
                    "result": None,
                    "run_name": in_memory.get("run_name"),
                    "error": None,
                    "execution_type": None,
                    "mlflow_trace_id": None,
                    "mlflow_experiment_name": None,
                    "mlflow_evaluation_run_id": None,
                }
            crew_logger.warning("Execution %s not found in database.", execution_id)
            return None

        # Only terminal statuses carry a result the caller can use; fetch
        # the full row (with the JSON blobs) just for those. In-flight
        # statuses answer straight from the slim probe with result=None —
        # the same value they returned before, without dragging a completed
        # prior payload through the driver on every 2s poll.
        in_flight = {
            "PENDING",
            "PREPARING",
            "RUNNING",
            "WAITING_FOR_APPROVAL",
            "STOPPING",
        }
        result_value = None
        full_row: Optional[ExecutionHistory] = None
        if (execution.status or "").upper() not in in_flight:
            full_row = await repository.get_execution_by_job_id(
                execution_id, group_ids=group_ids
            )
            if full_row is not None:
                result_value = full_row.result

        # getattr-guarded on purpose: a row loaded before a column existed (the
        # self-heal adds some) must not fail a poll.
        crew_id = getattr(full_row, "crew_id", None)
        flow_id = getattr(full_row, "flow_id", None)
        inputs = getattr(full_row, "inputs", None)
        return {
            "execution_id": execution_id,
            "status": execution.status,
            "created_at": execution.created_at,
            "completed_at": execution.completed_at,
            "result": result_value,
            # Completed-run actions need the saved definition and exact
            # configuration. The terminal lookup already loaded this row;
            # keep running-status polls free of configuration blobs.
            "crew_id": str(crew_id) if crew_id else None,
            "flow_id": str(flow_id) if flow_id else None,
            "inputs": mask_run_inputs(inputs) if inputs else None,
            "run_name": execution.run_name,
            "error": execution.error,
            "trigger_type": getattr(execution, "trigger_type", None),
            # Lets the trace poller skip task-states for chat runs.
            "execution_type": execution.execution_type,
            # Which runtime ran it. Decided once at creation and stamped on
            # the row; read back here so a finished run can SAY what ran it
            # — it was recorded from the start and surfaced nowhere.
            #
            # getattr: the column is added by the startup self-heal, and a
            # status read must not fail on a row object that predates it.
            # Status is on the hot path of every poll; a missing label is a
            # smaller failure than a run that cannot report its state.
            "harness": getattr(execution, "harness", None),
            # MLflow integration fields
            "mlflow_trace_id": execution.mlflow_trace_id,
            "mlflow_experiment_name": execution.mlflow_experiment_name,
            "mlflow_evaluation_run_id": execution.mlflow_evaluation_run_id,
        }
    except (
        Exception
    ) as e:  # noqa: BLE001 — a status read answers None; the error is logged
        crew_logger.exception(
            "Error getting execution status for %s: %s", execution_id, e
        )
        return None


async def read_status_detail(
    session: Optional[AsyncSession],
    execution_id: str,
    group_ids: Optional[List[str]] = None,
) -> Optional[Dict[str, object]]:
    """
    Get detailed execution status including task progress for the status endpoint.

    Args:
        execution_id: String ID of the execution
        group_ids: List of group IDs for filtering

    Returns:
        Dictionary with execution status, stop info, and task progress, or None
    """
    try:
        from src.repositories.execution_history_repository import (
            ExecutionHistoryRepository,
        )

        if not session:
            crew_logger.error(
                "No database session available for getting execution status detail"
            )
            return None

        repository = ExecutionHistoryRepository(session)
        execution = await repository.get_execution_by_job_id(
            execution_id, group_ids=group_ids
        )

        if not execution:
            return None

        progress = None
        if execution.status in ["RUNNING", "STOPPING"]:
            tasks = await repository.get_task_statuses_by_job_id(execution_id)

            if tasks:
                completed = [t for t in tasks if t.status == "completed"]
                running = [t for t in tasks if t.status == "running"]
                progress = {
                    "total_tasks": len(tasks),
                    "completed_tasks": len(completed),
                    "running_tasks": len(running),
                    "current_task": running[0].task_id if running else None,
                }

        return {
            "execution_id": execution_id,
            "status": execution.status,
            "is_stopping": getattr(execution, "is_stopping", False),
            "stopped_at": getattr(execution, "stopped_at", None),
            "stop_reason": getattr(execution, "stop_reason", None),
            "progress": progress,
        }
    except (
        Exception
    ) as e:  # noqa: BLE001 — a status read answers None; the error is logged
        crew_logger.exception(
            "Error getting execution status detail for %s: %s", execution_id, e
        )
        return None
