"""Deleting execution traces: one, a run's, a job's, a group's, or all of them.

``ExecutionTraceService`` inherits :class:`TraceDeletion`. The ``*_with_group_check``
variants first ask the run service whether the run belongs to one of the
caller's groups, and delete nothing when it does not.

Every method logs a failure with its traceback and re-raises it; the router
decides what the caller sees.
"""

from typing import List, Optional, Protocol

from sqlalchemy.exc import SQLAlchemyError

from src.core.logger import LoggerManager
from src.repositories.execution_trace_repository import ExecutionTraceRepository
from src.schemas.execution_trace import DeleteTraceResponse
from src.utils.user_context import GroupContext

logger = LoggerManager.get_instance().system


class _RunLookups(Protocol):
    """The run reads that authorize a delete (``RunRecordService``)."""

    async def get_run_by_id(
        self, execution_id: int, group_ids: Optional[List[str]] = None
    ) -> Optional[object]: ...

    async def get_run_by_job_id(
        self, job_id: str, group_ids: Optional[List[str]] = None
    ) -> Optional[object]: ...

    async def get_job_ids_for_groups(self, group_ids: List[str]) -> List[str]: ...


class _TraceStore(Protocol):
    """What the deletes need from the service that inherits them."""

    @property
    def repository(self) -> ExecutionTraceRepository: ...

    @property
    def execution_service(self) -> _RunLookups: ...


class TraceDeletion:
    """The trace delete methods of ``ExecutionTraceService``."""

    async def delete_trace(
        self: _TraceStore, trace_id: int
    ) -> Optional[DeleteTraceResponse]:
        """
        Delete a specific trace by ID.

        Args:
            trace_id: ID of the trace to delete

        Returns:
            DeleteTraceResponse with information about the deleted trace
        """
        try:
            trace = await self.repository.get_by_id(trace_id)
            if not trace:
                return None

            deleted_count = await self.repository.delete_by_id(trace_id)
            return DeleteTraceResponse(
                deleted_traces=deleted_count,
                message=f"Successfully deleted trace {trace_id}",
            )

        except SQLAlchemyError as e:
            logger.error(
                "Database error deleting trace %s: %s", trace_id, e, exc_info=True
            )
            raise
        except Exception as e:
            logger.error("Error deleting trace %s: %s", trace_id, e, exc_info=True)
            raise

    async def delete_trace_with_group_check(
        self: _TraceStore, trace_id: int, group_context: GroupContext
    ) -> Optional[DeleteTraceResponse]:
        """
        Delete a specific trace by ID with group authorization.

        Args:
            trace_id: ID of the trace to delete
            group_context: Group context for authorization

        Returns:
            DeleteTraceResponse with information about the deleted trace
        """
        try:
            trace = await self.repository.get_by_id(trace_id)
            if not trace:
                return None

            # Authorized through the trace's run
            if trace.job_id and group_context and group_context.group_ids:
                execution = await self.execution_service.get_run_by_job_id(
                    trace.job_id, group_ids=group_context.group_ids
                )
                if not execution:
                    return None  # Not authorized

            deleted_count = await self.repository.delete_by_id(trace_id)
            return DeleteTraceResponse(
                deleted_traces=deleted_count,
                message=f"Successfully deleted trace {trace_id}",
            )

        except SQLAlchemyError as e:
            logger.error(
                "Database error deleting trace %s: %s", trace_id, e, exc_info=True
            )
            raise
        except Exception as e:
            logger.error("Error deleting trace %s: %s", trace_id, e, exc_info=True)
            raise

    async def delete_traces_by_run_id(
        self: _TraceStore, run_id: int
    ) -> DeleteTraceResponse:
        """
        Delete all traces for a specific execution.

        Args:
            run_id: Database ID of the execution

        Returns:
            DeleteTraceResponse with information about deleted traces
        """
        try:
            deleted_count = await self.repository.delete_by_run_id(run_id)
            return DeleteTraceResponse(
                deleted_traces=deleted_count,
                message=f"Successfully deleted {deleted_count} traces for execution {run_id}",
            )

        except SQLAlchemyError as e:
            logger.error(
                "Database error deleting traces for execution %s: %s",
                run_id,
                e,
                exc_info=True,
            )
            raise
        except Exception as e:
            logger.error(
                "Error deleting traces for execution %s: %s", run_id, e, exc_info=True
            )
            raise

    async def delete_traces_by_run_id_with_group_check(
        self: _TraceStore, run_id: int, group_context: GroupContext
    ) -> DeleteTraceResponse:
        """
        Delete all traces for a specific execution with group authorization.

        Args:
            run_id: Database ID of the execution
            group_context: Group context for authorization

        Returns:
            DeleteTraceResponse with information about deleted traces
        """
        try:
            if group_context and group_context.group_ids:
                execution = await self.execution_service.get_run_by_id(
                    run_id, group_ids=group_context.group_ids
                )
                if not execution:
                    return DeleteTraceResponse(
                        deleted_traces=0,
                        message="Execution not found or not authorized",
                    )

            deleted_count = await self.repository.delete_by_run_id(run_id)
            return DeleteTraceResponse(
                deleted_traces=deleted_count,
                message=f"Successfully deleted {deleted_count} traces for execution {run_id}",
            )

        except SQLAlchemyError as e:
            logger.error(
                "Database error deleting traces for execution %s: %s",
                run_id,
                e,
                exc_info=True,
            )
            raise
        except Exception as e:
            logger.error(
                "Error deleting traces for execution %s: %s", run_id, e, exc_info=True
            )
            raise

    async def delete_traces_by_job_id(
        self: _TraceStore, job_id: str
    ) -> DeleteTraceResponse:
        """
        Delete all traces for a specific job.

        Args:
            job_id: String ID of the execution (job_id)

        Returns:
            DeleteTraceResponse with information about deleted traces
        """
        try:
            deleted_count = await self.repository.delete_by_job_id(job_id)
            return DeleteTraceResponse(
                deleted_traces=deleted_count,
                message=f"Successfully deleted {deleted_count} traces for job {job_id}",
            )

        except SQLAlchemyError as e:
            logger.error(
                "Database error deleting traces for job_id %s: %s",
                job_id,
                e,
                exc_info=True,
            )
            raise
        except Exception as e:
            logger.error(
                "Error deleting traces for job_id %s: %s", job_id, e, exc_info=True
            )
            raise

    async def delete_traces_by_job_id_with_group_check(
        self: _TraceStore, job_id: str, group_context: GroupContext
    ) -> DeleteTraceResponse:
        """
        Delete all traces for a specific job with group authorization.

        Args:
            job_id: String ID of the execution (job_id)
            group_context: Group context for authorization

        Returns:
            DeleteTraceResponse with information about deleted traces
        """
        try:
            if group_context and group_context.group_ids:
                execution = await self.execution_service.get_run_by_job_id(
                    job_id, group_ids=group_context.group_ids
                )
                if not execution:
                    return DeleteTraceResponse(
                        deleted_traces=0, message="Job not found or not authorized"
                    )

            deleted_count = await self.repository.delete_by_job_id(job_id)
            return DeleteTraceResponse(
                deleted_traces=deleted_count,
                message=f"Successfully deleted {deleted_count} traces for job {job_id}",
            )

        except SQLAlchemyError as e:
            logger.error(
                "Database error deleting traces for job_id %s: %s",
                job_id,
                e,
                exc_info=True,
            )
            raise
        except Exception as e:
            logger.error(
                "Error deleting traces for job_id %s: %s", job_id, e, exc_info=True
            )
            raise

    async def delete_all_traces(self: _TraceStore) -> DeleteTraceResponse:
        """
        Delete all execution traces.

        Returns:
            DeleteTraceResponse with information about deleted traces
        """
        try:
            deleted_count = await self.repository.delete_all()
            return DeleteTraceResponse(
                deleted_traces=deleted_count,
                message=f"Successfully deleted all traces ({deleted_count} total)",
            )

        except SQLAlchemyError as e:
            logger.error("Database error deleting all traces: %s", e, exc_info=True)
            raise
        except Exception as e:
            logger.error("Error deleting all traces: %s", e, exc_info=True)
            raise

    async def delete_all_traces_for_group(
        self: _TraceStore, group_context: GroupContext
    ) -> DeleteTraceResponse:
        """
        Delete all execution traces for a specific group.

        Args:
            group_context: Group context for authorization

        Returns:
            DeleteTraceResponse with information about deleted traces
        """
        try:
            if not group_context or not group_context.group_ids:
                return DeleteTraceResponse(
                    deleted_traces=0, message="No group context provided"
                )

            # Runs are ExecutionService's domain; the group's job ids come from it.
            job_ids = await self.execution_service.get_job_ids_for_groups(
                group_context.group_ids
            )
            if not job_ids:
                return DeleteTraceResponse(
                    deleted_traces=0, message="No executions found for group"
                )

            total_deleted = 0
            for job_id in job_ids:
                if job_id:
                    total_deleted += await self.repository.delete_by_job_id(job_id)

            return DeleteTraceResponse(
                deleted_traces=total_deleted,
                message=f"Successfully deleted {total_deleted} traces for group",
            )

        except SQLAlchemyError as e:
            logger.error("Database error deleting group traces: %s", e, exc_info=True)
            raise
        except Exception as e:
            logger.error("Error deleting group traces: %s", e, exc_info=True)
            raise
