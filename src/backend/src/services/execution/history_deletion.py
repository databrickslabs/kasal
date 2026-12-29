"""Deleting runs: history rows, their traces and logs, and the in-memory registries.

The three delete paths of ``ExecutionHistoryService`` — every run of the caller's
teamspaces, one run by id, one run by job id. Dependent rows (traces, logs) go
first so no foreign key is left pointing at a deleted run; the in-memory registries
of ``RunRecordService`` and ``kasal_service`` are cleared last.

The trace, log and recipe services are imported where they are used: they import
back into the execution package.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, List, Mapping, Optional, Sequence, Tuple

from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from src.repositories.execution_history_repository import ExecutionHistoryRepository
from src.schemas.execution_history import DeleteResponse

if TYPE_CHECKING:
    from src.services.execution.logs.writer import ExecutionLogsService
    from src.services.trace import ExecutionTraceService

logger = logging.getLogger(__name__)


def _forget_run(job_id: str) -> None:
    """Drop one run from both in-memory registries."""
    from src.services.execution.kasal_service import executions as crewai_executions
    from src.services.execution.run_records import RunRecordService

    if job_id in RunRecordService.executions:
        del RunRecordService.executions[job_id]
        logger.info("Removed execution %s from ExecutionService memory", job_id)
    if job_id in crewai_executions:
        del crewai_executions[job_id]
        logger.info("Removed execution %s from KasalExecutionService memory", job_id)


def _forget_runs(job_ids: Optional[Sequence[str]]) -> int:
    """Drop these runs (every run with None) from both registries; how many went."""
    from src.services.execution.kasal_service import executions as crewai_executions
    from src.services.execution.run_records import RunRecordService

    if job_ids is None:
        registry_count = len(RunRecordService.executions)
        crew_count = len(crewai_executions)
        RunRecordService.executions.clear()
        crewai_executions.clear()
    else:
        registry_count = crew_count = 0
        for job_id in job_ids:
            if job_id in RunRecordService.executions:
                del RunRecordService.executions[job_id]
                registry_count += 1
            if job_id in crewai_executions:
                del crewai_executions[job_id]
                crew_count += 1
    logger.info("Cleared %d in-memory executions from ExecutionService", registry_count)
    logger.info(
        "Cleared %d in-memory executions from KasalExecutionService", crew_count
    )
    return registry_count + crew_count


async def _delete_job_rows(
    trace_service: ExecutionTraceService,
    logs_service: ExecutionLogsService,
    job_ids: Sequence[str],
) -> Tuple[int, int]:
    """Delete the traces, then the logs, of these runs; the two counts."""
    trace_count = 0
    for job_id in job_ids:
        trace_count += await trace_service.repository.delete_by_job_id(job_id)
    log_count = 0
    for job_id in job_ids:
        log_count += await logs_service.delete_by_execution_id(job_id)
    return trace_count, log_count


def _run_deleted(
    execution_id: object,
    job_id: str,
    removed: Mapping[str, object],
    trace_count: int,
    log_count: int,
) -> DeleteResponse:
    """The response for one deleted run.

    ``removed`` is empty when the row went between the lookup and the delete, so
    its counts default to 0.
    """
    return DeleteResponse(
        success=True,
        message=f"Deleted execution {execution_id} (job_id: {job_id}), "
        f"{removed.get('task_status_count', 0)} task statuses, "
        f"{removed.get('error_trace_count', 0)} error traces, "
        f"{trace_count} traces, and {log_count} logs.",
    )


class ExecutionDeletionMixin:
    """The delete API of ``ExecutionHistoryService``."""

    session: AsyncSession
    history_repo: ExecutionHistoryRepository

    async def _delete_run_rows(self, job_id: str) -> Tuple[int, int]:
        """Delete one run's traces and logs; the two counts."""
        from src.services.execution.logs.writer import ExecutionLogsService
        from src.services.trace import ExecutionTraceService

        return await _delete_job_rows(
            ExecutionTraceService(self.session),
            ExecutionLogsService(self.session),
            [job_id],
        )

    async def delete_all_executions(
        self, group_ids: Optional[List[str]] = None
    ) -> DeleteResponse:
        """
        Delete all executions and their associated data for specified groups.

        Args:
            group_ids: List of group IDs to filter deletions. If provided, only
                      executions belonging to these groups will be deleted.
                      This ensures tenant isolation - users can only delete
                      executions from their own groups.

        Returns:
            DeleteResponse with information about the deleted data
        """
        from src.services.execution.logs.writer import ExecutionLogsService
        from src.services.recipes.recipes import WorkflowRecipeService
        from src.services.trace import ExecutionTraceService

        scope = f" for groups {group_ids}" if group_ids else " (all groups)"
        logger.info(
            "Attempting to delete all executions and their associated data%s", scope
        )
        job_ids: Optional[List[str]] = None
        try:
            trace_service = ExecutionTraceService(self.session)
            logs_service = ExecutionLogsService(self.session)
            # Recipes are distilled FROM these runs: they keep pointing at
            # source_job_ids that are about to stop existing, and keep feeding
            # exemplars into crew generation from crews the user believes they
            # erased. Their trial ledger measures the same runs. Both go with the
            # history. Done BEFORE the no-executions early return below, so a
            # library left behind by an earlier delete can still be cleared.
            recipe_counts = await WorkflowRecipeService(self.session).delete_for_groups(
                group_ids or None
            )
            if group_ids:
                job_ids = await self.history_repo.get_job_ids_for_groups(group_ids)
                if not job_ids:
                    # The request session commits on the way out, so the recipe
                    # deletion above still lands.
                    return DeleteResponse(
                        success=True,
                        message=(
                            "No executions found for the specified groups. "
                            f"Deleted {recipe_counts['recipe_count']} recipes and "
                            f"{recipe_counts['trial_count']} recipe trials."
                        ),
                    )
                trace_count, log_count = await _delete_job_rows(
                    trace_service, logs_service, job_ids
                )
            else:
                trace_count = await trace_service.repository.delete_all()
                log_count = await logs_service.delete_all_logs()
            result = await self.history_repo.delete_all_executions(group_ids=group_ids)
        except SQLAlchemyError:
            logger.exception("Database error deleting all executions")
            raise

        # A group-filtered delete clears only the runs it deleted.
        forgotten = _forget_runs(job_ids)
        return DeleteResponse(
            success=True,
            message=f"Deleted {result['run_count']} executions, "
            f"{result['task_status_count']} task statuses, "
            f"{result['error_trace_count']} error traces, {log_count} logs, "
            f"{trace_count} traces, {recipe_counts['recipe_count']} recipes, "
            f"{recipe_counts['trial_count']} recipe trials, "
            f"and {forgotten} in-memory executions.",
        )

    async def delete_execution(
        self, execution_id: int, group_ids: Optional[List[str]] = None
    ) -> Optional[DeleteResponse]:
        """
        Delete a specific execution and its associated data.

        Args:
            execution_id: ID of the execution to delete
            group_ids: List of group IDs for tenant filtering. The execution is
                only deleted if it belongs to one of these groups; otherwise the
                lookup returns None and the caller gets a 404 (cross-tenant
                deletes are denied).

        Returns:
            DeleteResponse with information about the deleted data
        """
        logger.info(
            "Attempting to delete execution %s and its associated data", execution_id
        )
        try:
            # Group-scoped: None when the run is not in the caller's groups.
            run = await self.history_repo.get_execution_by_id(
                execution_id, group_ids=group_ids
            )
            if not run:
                return None
            job_id = run.job_id
            trace_count, log_count = await self._delete_run_rows(job_id)
            # After the dependent rows; None: the row went since the lookup.
            removed = await self.history_repo.delete_execution(execution_id) or {}
        except SQLAlchemyError:
            logger.exception("Database error deleting execution %s", execution_id)
            raise
        _forget_run(job_id)
        return _run_deleted(execution_id, job_id, removed, trace_count, log_count)

    async def delete_execution_by_job_id(
        self, job_id: str, group_ids: Optional[List[str]] = None
    ) -> Optional[DeleteResponse]:
        """
        Delete a specific execution and its associated data by job_id (UUID).

        Args:
            job_id: The job_id (UUID) of the execution
            group_ids: List of group IDs for tenant filtering. The execution is
                only deleted if it belongs to one of these groups; otherwise the
                lookup returns None and the caller gets a 404 (cross-tenant
                deletes are denied).

        Returns:
            DeleteResponse with information about the deleted data
        """
        logger.info(
            "Attempting to delete execution with job_id %s and its associated data",
            job_id,
        )
        try:
            # Group-scoped: None when the run is not in the caller's groups.
            run = await self.history_repo.get_execution_by_job_id(
                job_id, group_ids=group_ids
            )
            if not run:
                return None
            trace_count, log_count = await self._delete_run_rows(job_id)
            # After the dependent rows; None: the row went since the lookup.
            removed = await self.history_repo.delete_execution_by_job_id(job_id) or {}
        except SQLAlchemyError:
            logger.exception("Database error deleting execution with job_id %s", job_id)
            raise
        _forget_run(job_id)
        return _run_deleted(run.id, job_id, removed, trace_count, log_count)
