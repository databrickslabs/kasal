"""Removing execution trace rows: one, a run's, a job's, all, or the old ones."""

from datetime import datetime

from sqlalchemy import delete
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql import Delete

from src.core.logger import LoggerManager
from src.models.execution_trace import ExecutionTrace
from src.utils.sql_rowcount import rowcount

logger = LoggerManager.get_instance().system


class ExecutionTraceDeletion:
    """Delete methods ``ExecutionTraceRepository`` inherits."""

    session: AsyncSession

    async def _delete_rows(self, stmt: Delete, what: str) -> int:
        """Run one DELETE and flush; on a database error roll back and re-raise."""
        try:
            result = await self.session.execute(stmt)
            await self.session.flush()
            return rowcount(result)
        except SQLAlchemyError as e:
            await self.session.rollback()
            logger.error("Database error deleting %s: %s", what, e, exc_info=True)
            raise

    async def delete_by_id(self, trace_id: int) -> int:
        """
        Delete an execution trace by ID.

        Args:
            trace_id: ID of the trace to delete

        Returns:
            Number of deleted records (0 or 1)
        """
        stmt = delete(ExecutionTrace).where(ExecutionTrace.id == trace_id)
        return await self._delete_rows(stmt, f"trace {trace_id}")

    async def delete_by_run_id(self, run_id: int) -> int:
        """
        Delete all execution traces by run_id.

        Args:
            run_id: Run ID to filter by

        Returns:
            Number of deleted records
        """
        stmt = delete(ExecutionTrace).where(ExecutionTrace.run_id == run_id)
        return await self._delete_rows(stmt, f"traces for run_id {run_id}")

    async def delete_by_job_id(self, job_id: str) -> int:
        """
        Delete all execution traces by job_id.

        Args:
            job_id: Job ID to filter by

        Returns:
            Number of deleted records
        """
        stmt = delete(ExecutionTrace).where(ExecutionTrace.job_id == job_id)
        return await self._delete_rows(stmt, f"traces for job_id {job_id}")

    async def delete_all(self) -> int:
        """
        Delete all execution traces.

        Returns:
            Number of deleted records
        """
        return await self._delete_rows(delete(ExecutionTrace), "all traces")

    async def delete_older_than(self, cutoff: datetime) -> int:
        """
        Delete all execution traces older than a cutoff date.

        Args:
            cutoff: Delete records with created_at before this datetime

        Returns:
            Number of deleted records
        """
        stmt = delete(ExecutionTrace).where(ExecutionTrace.created_at < cutoff)
        return await self._delete_rows(stmt, f"traces older than {cutoff}")
