"""The work a new run does off the request: its worker and its deferred rename.

``ExecutionService.create_execution`` (and ``resume_execution``) hand a run here
once its record exists:

* ``schedule_run`` starts the worker — a FastAPI background task when the request
  has them, else an asyncio task kept in the in-memory registry so a stop can
  cancel it. An error that escapes the run marks it FAILED.
* ``rename_run`` replaces the placeholder run name with the LLM's, in the database
  and the registry. Best effort: on any failure the placeholder stays.
* ``record_run_status`` writes a status the run reached, and drops a run that
  reached a terminal one from the registry.

The worker reaches ``run_crew_execution`` / ``_run_in_background`` through the
``RunHost`` it is given — the ``ExecutionService`` class — when it RUNS, not when
it is scheduled, so the entry point in force at run time is the one called.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from typing import Awaitable, Callable, Dict, Optional, Protocol

from sqlalchemy.ext.asyncio import AsyncSession

from src.core.logger import LoggerManager
from src.schemas.execution import (
    CrewConfig,
    ExecutionNameGenerationRequest,
    ExecutionStatus,
)
from src.services.execution import run_launch
from src.services.execution.naming import ExecutionNameService
from src.services.execution.run_records import RunRegistryEntry
from src.services.execution.status import ExecutionStatusService
from src.utils.user_context import GroupContext

crew_logger = LoggerManager.get_instance().crew

# A run in one of these is finished: its registry entry can go.
_TERMINAL_STATUSES = frozenset(
    {
        ExecutionStatus.COMPLETED.value,
        ExecutionStatus.FAILED.value,
        ExecutionStatus.STOPPED.value,
        ExecutionStatus.CANCELLED.value,
        ExecutionStatus.REJECTED.value,
    }
)


class RunHost(Protocol):
    """The run entry points the worker calls on ``ExecutionService``."""

    @staticmethod
    async def run_crew_execution(
        execution_id: str,
        config: CrewConfig,
        execution_type: str = "crew",
        group_context: Optional[GroupContext] = None,
        session: Optional[AsyncSession] = None,
    ) -> Dict[str, object]: ...

    @staticmethod
    async def _run_in_background(
        execution_id: str,
        config: CrewConfig,
        execution_type: str = "crew",
        group_context: Optional[GroupContext] = None,
        session: Optional[AsyncSession] = None,
    ) -> None: ...


class TaskQueue(Protocol):
    """What the worker uses of ``fastapi.BackgroundTasks``."""

    def add_task(self, func: Callable[[], Awaitable[None]]) -> None: ...


@dataclass(frozen=True)
class RunStart:
    """A run to start: which one, from what config, as what type, for whom."""

    execution_id: str
    config: CrewConfig
    execution_type: str
    group_context: Optional[GroupContext]


@dataclass(frozen=True)
class RunNaming:
    """What the LLM names a run from."""

    agents_yaml: Dict[str, object]
    tasks_yaml: Dict[str, object]
    model: Optional[str]


async def _mark_escaped_failure(
    run: RunStart, error: Exception, task_logger: logging.Logger
) -> None:
    """Mark FAILED a run whose error escaped ``run_crew_execution``.

    The fallback for when the run's own status update did not happen. A failure
    here is logged and dropped: the worker must not raise into the server.
    """
    task_logger.error(
        "[run_execution_task] Fallback: Attempting to update status to FAILED "
        "for execution_id: %s due to escaped task error.",
        run.execution_id,
    )
    try:
        await ExecutionStatusService.update_status(
            job_id=run.execution_id,
            status="failed",
            message=f"Execution failed due to error: {str(error)}",
        )
        task_logger.info(
            "[run_execution_task] Fallback: Successfully committed FAILED status "
            "for %s due to escaped task error.",
            run.execution_id,
        )
    except Exception as status_ex:
        task_logger.exception(
            "[run_execution_task] Fallback: Failed to update status for %s: %s",
            run.execution_id,
            status_ex,
        )


async def _run_request_task(host: RunHost, run: RunStart) -> None:
    """The FastAPI background task: run it, and mark it FAILED if an error escapes."""
    task_logger = run_launch.launch_logger(run.execution_type)
    task_logger.info(
        "[run_execution_task] Background task started for execution_id: %s",
        run.execution_id,
    )
    try:
        task_logger.debug(
            "[run_execution_task] Calling ExecutionService.run_crew_execution "
            "for execution_id: %s",
            run.execution_id,
        )
        await host.run_crew_execution(
            execution_id=run.execution_id,
            config=run.config,
            execution_type=run.execution_type,
            group_context=run.group_context,
            # A BackgroundTask runs in the request's task, with the request
            # session still OPEN: None goes through routed_scoped_session, which
            # reuses it, and the router commits the run's writes when the
            # request ends.
            session=None,
        )
        task_logger.info(
            "[run_execution_task] ExecutionService.run_crew_execution completed "
            "for execution_id: %s",
            run.execution_id,
        )
    except Exception as task_error:
        # An error that escapes run_crew_execution (e.g., if it re-raises).
        task_logger.exception(
            "[run_execution_task] Error escaped from "
            "ExecutionService.run_crew_execution for execution_id: %s: %s",
            run.execution_id,
            str(task_error),
        )
        await _mark_escaped_failure(run, task_error, task_logger)
    task_logger.info(
        "[run_execution_task] Background task finished for execution_id: %s",
        run.execution_id,
    )


def _start_asyncio_task(
    host: RunHost, run: RunStart, registry: Dict[str, RunRegistryEntry]
) -> None:
    """Start the worker as an asyncio task, kept in the registry for a stop."""
    logger = run_launch.launch_logger(run.execution_type)
    logger.warning(
        "[ExecutionService.create_execution] FastAPI BackgroundTasks not available "
        "for %s, using asyncio.create_task.",
        run.execution_id,
    )
    task = asyncio.create_task(
        host._run_in_background(
            execution_id=run.execution_id,
            config=run.config,
            execution_type=run.execution_type,
            group_context=run.group_context,
            # None, not the request's session: a spawned task must route its
            # own session, never reuse the request's connection.
            session=None,
        )
    )
    if run.execution_id in registry:
        registry[run.execution_id]["task"] = task
        logger.debug(
            "[ExecutionService.create_execution] Stored asyncio task reference for %s",
            run.execution_id,
        )
    logger.info(
        "[ExecutionService.create_execution] Launched _run_in_background task via "
        "asyncio for execution_id: %s",
        run.execution_id,
    )


def schedule_run(
    host: RunHost,
    background_tasks: Optional[TaskQueue],
    run: RunStart,
    registry: Dict[str, RunRegistryEntry],
) -> None:
    """Start the run's worker: a FastAPI background task, else an asyncio task."""
    if not background_tasks:
        _start_asyncio_task(host, run, registry)
        return

    async def run_execution_task() -> None:
        await _run_request_task(host, run)

    background_tasks.add_task(run_execution_task)
    run_launch.launch_logger(run.execution_type).info(
        "[ExecutionService.create_execution] Added run_execution_task to FastAPI "
        "BackgroundTasks for execution_id: %s",
        run.execution_id,
    )


async def run_in_background(
    host: RunHost, run: RunStart, session: Optional[AsyncSession]
) -> None:
    """Run an execution as an asyncio task, outside any request.

    An error is logged, not raised: ``run_crew_execution`` updates the status
    before it raises, so there is nothing left to record.
    """
    task_logger = LoggerManager.get_instance().crew
    task_logger.info(
        "[_run_in_background] Asyncio background task started for execution_id: %s",
        run.execution_id,
    )
    try:
        task_logger.debug(
            "[_run_in_background] Calling ExecutionService.run_crew_execution for "
            "execution_id: %s",
            run.execution_id,
        )
        await host.run_crew_execution(
            execution_id=run.execution_id,
            config=run.config,
            execution_type=run.execution_type,
            group_context=run.group_context,
            session=session,
        )
        task_logger.info(
            "[_run_in_background] ExecutionService.run_crew_execution completed for "
            "execution_id: %s",
            run.execution_id,
        )
    except Exception as e:
        task_logger.error(
            "[_run_in_background] Error during ExecutionService.run_crew_execution "
            "for execution_id: %s: %s",
            run.execution_id,
            str(e),
            exc_info=True,
        )
    task_logger.info(
        "[_run_in_background] Asyncio background task finished for execution_id: %s",
        run.execution_id,
    )


async def rename_run(
    registry: Dict[str, RunRegistryEntry],
    execution_id: str,
    naming: RunNaming,
    group_context: Optional[GroupContext],
) -> None:
    """Generate the descriptive run name OFF the critical path and apply it.

    The naming completion used to be awaited inline in create_execution, adding a
    full LLM roundtrip (1-10+s on reasoning models) before every run could start.
    The run starts under a placeholder instead; this renames it in the DB and the
    in-memory registry when the LLM returns. Any failure — the model, its
    credentials, the write — is non-fatal: the placeholder simply remains.
    """
    # Looked up when this runs, as it always was for this write.
    from src.services.execution.status import ExecutionStatusService

    try:
        name_service = ExecutionNameService.create(None)
        request = ExecutionNameGenerationRequest(
            agents_yaml=naming.agents_yaml,
            tasks_yaml=naming.tasks_yaml,
            model=naming.model,
        )
        response = await name_service.generate_execution_name(request, group_context)
        new_name = (response.name or "").strip()
        if not new_name:
            return
        await ExecutionStatusService.update_run_name(execution_id, new_name)
        # Keep the in-memory fallback (used when the DB row is missing)
        # consistent with the renamed record.
        mem_entry = registry.get(execution_id)
        if mem_entry is not None:
            mem_entry["run_name"] = new_name
    except Exception as e:
        crew_logger.warning(
            "[ExecutionService] Deferred run-name generation failed for %s "
            "(placeholder name kept): %s",
            execution_id,
            e,
            exc_info=True,
        )


async def record_run_status(
    registry: Dict[str, RunRegistryEntry],
    execution_id: str,
    status: str,
    result: Optional[Dict[str, object]],
) -> None:
    """Write the run's status; a terminal one also drops it from the registry.

    An error is logged, not raised. The status service is looked up when this
    runs, as it always was for this write.
    """
    from src.services.execution.status import ExecutionStatusService

    try:
        success = await ExecutionStatusService.update_status(
            job_id=execution_id,
            status=status,
            message=f"Status updated to {status}",
            result=result,
        )
    except Exception as e:
        crew_logger.exception("Error updating execution status: %s", e)
        return
    if not success:
        crew_logger.error(
            "Failed to update execution %s status to %s", execution_id, status
        )
        return
    crew_logger.info("Updated execution %s status to %s", execution_id, status)
    # Releasing the entry also releases its asyncio.Task, so the coroutine is GC'd.
    if status in _TERMINAL_STATUSES:
        registry.pop(execution_id, None)
        crew_logger.debug("Cleaned up in-memory execution entry for %s", execution_id)
