"""Deleting runs, with the rows that hang off them.

A run takes its task statuses and error traces with it, then any flow state that
no surviving run references. Every method works on the session it is handed and
commits only when the caller passes ``commit=True``; on failure it rolls back
only what it would otherwise have committed, and re-raises.
"""

import logging
from dataclasses import dataclass
from datetime import datetime
from typing import Dict, Iterable, List, Optional, Union

from sqlalchemy import delete, func
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.future import select
from sqlalchemy.sql.elements import ColumnElement

from src.models.billing import LLMUsageBilling
from src.models.execution_history import ErrorTrace, ExecutionHistory, TaskStatus
from src.models.execution_trace import ExecutionTrace
from src.models.flow_state import FlowState
from src.utils.sql_rowcount import rowcount

logger = logging.getLogger(__name__)

#: What deleting one run reports: its ``execution_id`` and ``job_id``, and how
#: many task status, error trace and flow state rows went with it.
RunDeletion = Dict[str, Union[int, str]]


@dataclass(frozen=True)
class _RunKey:
    """The identifiers one run's dependent rows are found by."""

    execution_id: int
    job_id: str
    flow_uuid: Optional[str]


def _no_runs() -> Dict[str, int]:
    return {
        "run_count": 0,
        "task_status_count": 0,
        "error_trace_count": 0,
        "flow_state_count": 0,
    }


class ExecutionHistoryDeletion:
    """Run deletion for ``ExecutionHistoryRepository``."""

    session: AsyncSession

    @staticmethod
    async def _delete_orphaned_flow_states(
        session: AsyncSession, flow_uuids: Iterable[Optional[str]]
    ) -> int:
        """
        Delete flow_states rows nothing references any more.

        ``flow_states`` is append-only — one row per flow method completion —
        and holds the mid-graph state a flow resumes from. It has no foreign key
        to executionhistory, so deleting an execution used to leave its state
        behind forever; a workspace that ran flows and then cleared its history
        kept every state row it had ever written.

        MUST be called AFTER the executionhistory rows are deleted: a flow_uuid
        can be shared by several executions (a resume chain reuses the source's
        state id), so "orphaned" means "no SURVIVING execution references it".
        Deleting on the strength of the rows being removed alone would pull the
        state out from under a run that is still there.

        Args:
            session: Session to delete on
            flow_uuids: flow_uuid values from the executions just deleted

        Returns:
            Number of flow_states rows deleted
        """
        uuids = {u for u in flow_uuids if u}
        if not uuids:
            return 0

        still_referenced = select(ExecutionHistory.flow_uuid).where(
            ExecutionHistory.flow_uuid.in_(uuids)
        )
        result = await session.execute(
            delete(FlowState).where(
                FlowState.flow_uuid.in_(uuids),
                FlowState.flow_uuid.notin_(still_referenced),
            )
        )
        count = rowcount(result) or 0
        if count:
            logger.info("Deleted %s orphaned flow_states row(s)", count)
        return count

    async def _get_execution_by_id_internal(
        self, session: AsyncSession, execution_id: int
    ) -> Optional[ExecutionHistory]:
        """Internal method to get execution by ID using provided session."""
        stmt = select(ExecutionHistory).where(ExecutionHistory.id == execution_id)
        result = await session.execute(stmt)
        return result.scalars().first()

    async def _get_execution_by_job_id_internal(
        self, session: AsyncSession, job_id: str
    ) -> Optional[ExecutionHistory]:
        """Internal method to get execution by job ID using provided session."""
        stmt = select(ExecutionHistory).where(ExecutionHistory.job_id == job_id)
        result = await session.execute(stmt)
        return result.scalars().first()

    async def delete_execution(self, execution_id: int) -> Optional[RunDeletion]:
        """
        Delete a specific execution and its associated data.

        Args:
            execution_id: ID of the execution

        Returns:
            Dictionary with deletion counts or None if execution not found
        """
        # ALWAYS use the session passed to the repository
        # Never create our own session - this breaks transaction boundaries
        if not self.session:
            raise RuntimeError("ExecutionHistoryRepository requires a session")

        # Use the provided session without committing
        # The database router or service layer will handle commits
        return await self._delete_execution_with_session(
            self.session, execution_id, commit=False
        )

    async def _delete_execution_with_session(
        self, session: AsyncSession, execution_id: int, commit: bool = False
    ) -> Optional[RunDeletion]:
        """Delete run ``execution_id`` on ``session``; commit only if asked."""
        logger.debug(
            "[DELETE] Starting deletion of execution %s, commit=%s, session=%s",
            execution_id,
            commit,
            id(session),
        )
        try:
            # Get the run first to check existence and get job_id
            run = await self._get_execution_by_id_internal(session, execution_id)
            if not run:
                logger.warning("[DELETE] Execution %s not found", execution_id)
                return None
            key = _RunKey(execution_id, run.job_id, run.flow_uuid)
            return await self._delete_run(
                session, key, ExecutionHistory.id == execution_id, commit
            )
        except Exception:
            if commit:
                await session.rollback()
            raise

    async def delete_execution_by_job_id(self, job_id: str) -> Optional[RunDeletion]:
        """
        Delete a specific execution and its associated data by job_id.

        Args:
            job_id: Job ID of the execution

        Returns:
            Dictionary with deletion counts or None if execution not found
        """
        # ALWAYS use the session passed to the repository
        if not self.session:
            raise RuntimeError("ExecutionHistoryRepository requires a session")
        return await self._delete_execution_by_job_id_with_session(
            self.session, job_id, commit=False
        )

    async def _delete_execution_by_job_id_with_session(
        self, session: AsyncSession, job_id: str, commit: bool = False
    ) -> Optional[RunDeletion]:
        """Delete the run with ``job_id`` on ``session``; commit only if asked."""
        try:
            run = await self._get_execution_by_job_id_internal(session, job_id)
            if not run:
                return None
            key = _RunKey(run.id, job_id, run.flow_uuid)
            return await self._delete_run(
                session, key, ExecutionHistory.job_id == job_id, commit
            )
        except Exception:
            if commit:
                await session.rollback()
            raise

    async def _delete_run(
        self,
        session: AsyncSession,
        key: _RunKey,
        run_filter: ColumnElement[bool],
        commit: bool,
    ) -> RunDeletion:
        """Delete one run's task statuses and error traces, the run row
        (``run_filter``), then any flow state nothing references any more."""
        task_status_result = await session.execute(
            delete(TaskStatus).where(TaskStatus.job_id == key.job_id)
        )
        error_trace_result = await session.execute(
            delete(ErrorTrace).where(ErrorTrace.run_id == key.execution_id)
        )
        run_result = await session.execute(delete(ExecutionHistory).where(run_filter))
        logger.debug(
            "[DELETE] Deleted execution record, affected rows: %s",
            rowcount(run_result),
        )

        # After the run is gone, so "still referenced" is accurate.
        flow_state_count = await self._delete_orphaned_flow_states(
            session, [key.flow_uuid]
        )

        # Flush to ensure operations are sent to database
        await session.flush()
        # Commit only when the caller asked for it; this repository never owns a session
        if commit:
            await session.commit()

        logger.debug("[DELETE] Successfully deleted execution %s", key.execution_id)
        return {
            "execution_id": key.execution_id,
            "job_id": key.job_id,
            "task_status_count": rowcount(task_status_result),
            "error_trace_count": rowcount(error_trace_result),
            "flow_state_count": flow_state_count,
        }

    async def delete_all_executions(
        self, group_ids: Optional[List[str]] = None
    ) -> Dict[str, int]:
        """
        Delete all executions and associated data for specified groups.

        Args:
            group_ids: List of group IDs to filter deletions. If provided, only
                      executions belonging to these groups will be deleted.
                      If None, deletes ALL executions (admin/system access only).

        Returns:
            Dictionary with deletion counts
        """
        # ALWAYS use the session passed to the repository
        if not self.session:
            raise RuntimeError("ExecutionHistoryRepository requires a session")
        return await self._delete_all_executions_with_session(
            self.session, group_ids=group_ids, commit=False
        )

    async def _delete_all_executions_with_session(
        self,
        session: AsyncSession,
        group_ids: Optional[List[str]] = None,
        commit: bool = False,
    ) -> Dict[str, int]:
        """Delete every run of ``group_ids`` (no groups: every run) on ``session``."""
        try:
            if group_ids and len(group_ids) > 0:
                counts = await self._delete_group_runs(session, group_ids)
                if counts is None:
                    return _no_runs()
            else:
                counts = await self._delete_every_run(session)

            # Flush to ensure operations are sent to database
            await session.flush()
            # Commit only when the caller asked for it; this repository never owns a session
            if commit:
                await session.commit()
            return counts
        except Exception:
            if commit:
                await session.rollback()
            raise

    async def _delete_group_runs(
        self, session: AsyncSession, group_ids: List[str]
    ) -> Optional[Dict[str, int]]:
        """Delete the runs of ``group_ids`` and every row that references them.

        Returns None when the groups have no runs (nothing was deleted).
        """
        exec_result = await session.execute(
            select(
                ExecutionHistory.id,
                ExecutionHistory.job_id,
                ExecutionHistory.flow_uuid,
            ).where(ExecutionHistory.group_id.in_(group_ids))
        )
        executions = exec_result.fetchall()
        execution_ids = [row[0] for row in executions]
        job_ids = [row[1] for row in executions]
        flow_uuids = [row[2] for row in executions]
        if not execution_ids:
            return None

        task_status_result = await session.execute(
            delete(TaskStatus).where(TaskStatus.job_id.in_(job_ids))
        )
        error_trace_result = await session.execute(
            delete(ErrorTrace).where(ErrorTrace.run_id.in_(execution_ids))
        )
        # Execution traces (FK to executionhistory.id and .job_id)
        await session.execute(
            delete(ExecutionTrace).where(ExecutionTrace.run_id.in_(execution_ids))
        )
        await session.execute(
            delete(ExecutionTrace).where(ExecutionTrace.job_id.in_(job_ids))
        )
        # Billing records (FK to executionhistory.job_id)
        await session.execute(
            delete(LLMUsageBilling).where(LLMUsageBilling.execution_id.in_(job_ids))
        )
        await session.execute(
            delete(ExecutionHistory).where(ExecutionHistory.group_id.in_(group_ids))
        )

        # Flow method state, once nothing references it. Another group can
        # legitimately share a flow_uuid, so this is filtered on surviving
        # references rather than wiping the table.
        flow_state_count = await self._delete_orphaned_flow_states(session, flow_uuids)
        return {
            "run_count": len(execution_ids),
            "task_status_count": rowcount(task_status_result),
            "error_trace_count": rowcount(error_trace_result),
            "flow_state_count": flow_state_count,
        }

    @staticmethod
    async def _delete_every_run(session: AsyncSession) -> Dict[str, int]:
        """Delete every run and every row that references one (admin/system access)."""
        task_status_result = await session.execute(delete(TaskStatus))
        error_trace_result = await session.execute(delete(ErrorTrace))
        # Execution traces (FK to executionhistory.id and .job_id)
        await session.execute(delete(ExecutionTrace))
        # Billing records (FK to executionhistory.job_id)
        await session.execute(delete(LLMUsageBilling))

        count_result = await session.execute(
            select(func.count()).select_from(ExecutionHistory)
        )
        run_count = count_result.scalar() or 0
        await session.execute(delete(ExecutionHistory))

        # Every execution is gone, so every flow state is orphaned.
        flow_state_result = await session.execute(delete(FlowState))
        return {
            "run_count": run_count,
            "task_status_count": rowcount(task_status_result),
            "error_trace_count": rowcount(error_trace_result),
            "flow_state_count": rowcount(flow_state_result) or 0,
        }

    async def delete_older_than(self, cutoff: datetime) -> Dict[str, int]:
        """
        Delete execution history records older than a cutoff date, including
        associated taskstatus and errortrace rows.

        Args:
            cutoff: Delete records with created_at before this datetime

        Returns:
            Dictionary with deletion counts for each table
        """
        if not self.session:
            raise RuntimeError("ExecutionHistoryRepository requires a session")

        try:
            return await self._delete_runs_before(cutoff)
        except Exception as e:
            logger.error(
                "Error deleting execution history older than %s: %s",
                cutoff,
                e,
                exc_info=True,
            )
            raise

    async def _delete_runs_before(self, cutoff: datetime) -> Dict[str, int]:
        """Delete the runs created before ``cutoff`` with their dependent rows."""
        exec_result = await self.session.execute(
            select(
                ExecutionHistory.id,
                ExecutionHistory.job_id,
                ExecutionHistory.flow_uuid,
            ).where(ExecutionHistory.created_at < cutoff)
        )
        executions = exec_result.fetchall()
        execution_ids = [row[0] for row in executions]
        job_ids = [row[1] for row in executions]
        flow_uuids = [row[2] for row in executions]
        if not execution_ids:
            return {
                "executionhistory": 0,
                "taskstatus": 0,
                "errortrace": 0,
                "flow_states": 0,
            }

        task_status_result = await self.session.execute(
            delete(TaskStatus).where(TaskStatus.job_id.in_(job_ids))
        )
        error_trace_result = await self.session.execute(
            delete(ErrorTrace).where(ErrorTrace.run_id.in_(execution_ids))
        )
        run_result = await self.session.execute(
            delete(ExecutionHistory).where(ExecutionHistory.created_at < cutoff)
        )

        # Flow method state for the purged runs. flow_states has no FK to
        # executionhistory, so housekeeping never reached it and the table
        # grew without bound on any workspace that ran flows.
        flow_state_count = await self._delete_orphaned_flow_states(
            self.session, flow_uuids
        )
        await self.session.flush()

        return {
            "executionhistory": rowcount(run_result),
            "taskstatus": rowcount(task_status_result),
            "errortrace": rowcount(error_trace_result),
            "flow_states": flow_state_count,
        }
