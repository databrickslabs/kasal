"""
Repository for execution history data access.

This module provides database operations for execution history models.
"""

import json
import logging
from datetime import datetime
from typing import Any, Dict, List, Optional, Sequence, Union
from uuid import UUID

from sqlalchemy import Text, cast, func, update
from sqlalchemy.engine import Row
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.future import select

from src.models.execution_history import ExecutionHistory, TaskStatus
from src.models.execution_status import ExecutionStatus
from src.repositories.execution_history.checkpoints import ExecutionCheckpoints
from src.repositories.execution_history.deletion import ExecutionHistoryDeletion
from src.utils.sql_in_list import in_values

# Removed async_session_factory import - using injected session only

logger = logging.getLogger(__name__)


#: Characters of the serialized ``result`` a list row carries. Enough for a
#: status line in a table; the whole payload stays on the detail endpoints.
RESULT_PREVIEW_CHARS = 280


def execution_summary_columns() -> tuple:
    """The columns a run LIST needs — never the ``result``/``inputs`` blobs.

    LLM results and crew YAML are routinely 10-150 KB per row, and a list page
    is up to 100 rows. The small JSON fields list views still read (execution
    type and flow id for rows written before those columns existed, and the
    model) are extracted in SQL; ``result`` contributes only a truncated
    preview.
    """
    run = ExecutionHistory
    return (
        run.id,
        run.job_id,
        run.status,
        run.created_at,
        run.completed_at,
        run.run_name,
        run.error,
        run.group_id,
        run.group_email,
        run.execution_type,
        run.harness,
        run.trigger_type,
        run.flow_id,
        run.crew_id,
        run.flow_uuid,
        run.checkpoint_status,
        run.checkpoint_method,
        run.mlflow_trace_id,
        run.mlflow_experiment_name,
        run.mlflow_evaluation_run_id,
        run.inputs["execution_type"].as_string().label("input_execution_type"),
        run.inputs["flow_id"].as_string().label("input_flow_id"),
        run.inputs["model"].as_string().label("model"),
        func.substr(cast(run.result, Text), 1, RESULT_PREVIEW_CHARS).label(
            "result_preview"
        ),
    )


class ExecutionHistoryRepository(ExecutionCheckpoints, ExecutionHistoryDeletion):
    """Repository for execution history data access operations."""

    def __init__(self, session: AsyncSession):
        """Initialize with required session."""
        self.session = session

    async def reload(self, run: ExecutionHistory) -> ExecutionHistory:
        """Re-read a run after commit so server-side defaults are populated."""
        await self.session.refresh(run)
        return run

    async def save(self) -> None:
        """Flush pending attribute changes on already-tracked runs."""
        await self.session.flush()

    async def latest_result_with_keys(
        self,
        keys: List[str],
        *,
        group_ids: Sequence[str],
        job_id: Optional[str] = None,
    ) -> Optional[dict]:
        """The most recent run IN ``group_ids`` whose ``result`` dict holds ALL of ``keys``.

        Serves the UCMV validator's fallback lookup. ``group_ids`` is required and
        an empty scope returns None: this read used to span every tenant, so one
        workspace's run picked up another's metric-view YAML (audit V3-1).
        ``job_id`` narrows it to that one run. Filtering the decoded dict (not
        ``result::text LIKE``) checks real keys and works on every dialect.
        """
        if not group_ids:
            return None
        stmt = select(ExecutionHistory.result).where(
            ExecutionHistory.result.isnot(None),
            ExecutionHistory.group_id.in_(list(group_ids)),
        )
        if job_id is not None:
            stmt = stmt.where(ExecutionHistory.job_id == job_id)
        result = await self.session.execute(
            stmt.order_by(ExecutionHistory.created_at.desc()).limit(50)
        )
        for (data,) in result.all():
            if isinstance(data, str):
                try:
                    data = json.loads(data)
                except ValueError:
                    continue
            if isinstance(data, dict) and all(k in data for k in keys):
                return data
        return None

    async def find_recent_results_containing(
        self, key: str, *, group_ids: Sequence[str], limit: int = 20
    ) -> List[ExecutionHistory]:
        """Recent runs IN ``group_ids`` whose decoded ``result`` contains ``key``.

        Serves the UCMV re-evaluation tool's scan for prior runs that recorded
        ``untranslatable_items``. Empty ``group_ids`` returns nothing (audit V3-1).
        Filters in Python over a bounded, ordered window so it behaves the same on
        SQLite and Lakebase. Returns the ORM rows.
        """
        if not group_ids:
            return []
        result = await self.session.execute(
            select(ExecutionHistory)
            .where(
                ExecutionHistory.result.isnot(None),
                ExecutionHistory.group_id.in_(list(group_ids)),
            )
            .order_by(ExecutionHistory.created_at.desc())
            .limit(max(limit * 5, 50))
        )
        out: List[ExecutionHistory] = []
        for run in result.scalars().all():
            data = run.result
            text = data if isinstance(data, str) else json.dumps(data, default=str)
            if key in text:
                out.append(run)
                if len(out) >= limit:
                    break
        return out

    async def insert(
        self, run: ExecutionHistory, commit: bool = False
    ) -> ExecutionHistory:
        """Persist a new run row.

        ``commit`` is opt-in because the two callers differ: the scheduler owns
        its session and must commit so the spawned run can see the row, while a
        request-scoped caller leaves the commit to the router. Refresh follows the
        commit so server-side defaults (id, created_at) are populated.
        """
        self.session.add(run)
        if commit:
            await self.session.commit()
            await self.session.refresh(run)
        else:
            await self.session.flush()
        return run

    async def remove(self, run: ExecutionHistory, commit: bool = True) -> None:
        """Delete a run row.

        Commits by default: the callers own their session and expect the row gone
        when this returns.
        """
        await self.session.delete(run)
        if commit:
            await self.session.commit()

    async def get_execution_history(
        self,
        limit: int = 50,
        offset: int = 0,
        group_ids: Optional[List[str]] = None,
        full: bool = False,
    ) -> tuple[List[Any], int]:
        """
        Get paginated execution history with group filtering.

        Args:
            limit: Maximum number of items to return
            offset: Number of items to skip
            group_ids: List of group IDs for filtering
            full: Load whole rows (``result``, ``inputs`` and every other
                column). By default rows are :func:`execution_summary_columns`
                projections, with attribute access by column name.

        Returns:
            Tuple of (runs, total count)
        """
        # Use the session from the repository
        if not self.session:
            raise RuntimeError("ExecutionHistoryRepository requires a session")
        session = self.session

        # No scope means no rows, never "all tenants" — the same rule as
        # ExecutionRepository._history_filter (audit V2). There is no system
        # caller of this list; cleanup uses ExecutionRepository(system_level=True).
        if not group_ids:
            return [], 0
        base_filter = ExecutionHistory.group_id.in_(group_ids)

        # Get total count
        count_stmt = (
            select(func.count()).select_from(ExecutionHistory).where(base_filter)
        )
        total_count_result = await session.execute(count_stmt)
        total_count = total_count_result.scalar() or 0

        # Get paginated runs — summary columns only unless asked for payloads.
        stmt = (
            select(*((ExecutionHistory,) if full else execution_summary_columns()))
            .where(base_filter)
            .order_by(ExecutionHistory.created_at.desc())
            .offset(offset)
            .limit(limit)
        )
        result = await session.execute(stmt)
        runs = list(result.scalars().all() if full else result.all())

        return runs, total_count

    async def get_job_ids_for_groups(self, group_ids: List[str]) -> List[str]:
        """Job ids belonging to any of these groups."""
        if not group_ids:
            return []
        result = await self.session.execute(
            select(ExecutionHistory.job_id).where(
                ExecutionHistory.group_id.in_(group_ids)
            )
        )
        return [row[0] for row in result.fetchall()]

    async def get_recent(
        self, limit: int, status: Optional[str] = None
    ) -> List[ExecutionHistory]:
        """Most recent runs, newest first, optionally filtered to one status.

        Recipe mining and the effectiveness report both read runs in bulk; they
        used to build this query themselves against ExecutionHistory, which is
        this repository's table.
        """
        stmt = select(ExecutionHistory)
        if status is not None:
            stmt = stmt.where(ExecutionHistory.status == status)
        stmt = stmt.order_by(ExecutionHistory.created_at.desc()).limit(limit)
        result = await self.session.execute(stmt)
        return list(result.scalars().all())

    async def get_execution_by_id(
        self, execution_id: int, group_ids: Optional[List[str]] = None
    ) -> Optional[ExecutionHistory]:
        """
        Get a specific execution by ID with group filtering.

        Args:
            execution_id: ID of the execution
            group_ids: List of group IDs for filtering

        Returns:
            Run object if found, None otherwise
        """
        if not self.session:
            raise RuntimeError("ExecutionHistoryRepository requires a session")
        session = self.session

        filters = [ExecutionHistory.id == execution_id]

        # Add group filtering
        if group_ids and len(group_ids) > 0:
            filters.append(ExecutionHistory.group_id.in_(group_ids))

        stmt = select(ExecutionHistory).where(*filters)
        result = await session.execute(stmt)
        return result.scalars().first()

    async def get_execution_by_job_id(
        self, job_id: str, group_ids: Optional[List[str]] = None
    ) -> Optional[ExecutionHistory]:
        """
        Get a specific execution by job_id with group filtering.

        Args:
            job_id: Job ID of the execution
            group_ids: List of group IDs for filtering

        Returns:
            Run object if found, None otherwise
        """
        if not self.session:
            raise RuntimeError("ExecutionHistoryRepository requires a session")
        session = self.session

        filters = [ExecutionHistory.job_id == job_id]

        # Add group filtering
        if group_ids and len(group_ids) > 0:
            filters.append(ExecutionHistory.group_id.in_(group_ids))

        stmt = select(ExecutionHistory).where(*filters)
        result = await session.execute(stmt)
        return result.scalars().first()

    async def get_execution_statuses_by_job_ids(
        self, job_ids: List[str]
    ) -> List[Row[Any]]:
        """Scalar status snapshots for the internal poller, in one query."""
        result = await self.session.execute(
            select(
                ExecutionHistory.job_id,
                ExecutionHistory.status,
                ExecutionHistory.completed_at,
            ).where(in_values(ExecutionHistory.job_id, job_ids))
        )
        return list(result.all())

    async def get_execution_summary_by_job_id(
        self, job_id: str, group_ids: Optional[List[str]] = None
    ) -> Optional[Row[Any]]:
        """Slim scalar-only lookup for hot polling paths.

        The full-row variant drags the result/inputs/partial_results/checkpoint
        JSON blobs through the driver on every poll just to authorize access or
        report a RUNNING status; this selects every scalar column the polling
        responses need and none of the blobs. Returns a Row (or None) with
        ``.id``, ``.job_id``, ``.group_id``, ``.status``, ``.run_name``,
        ``.error``, ``.created_at``, ``.completed_at``, ``.execution_type``,
        ``.trigger_type`` and the mlflow fields.
        """
        if not self.session:
            raise RuntimeError("ExecutionHistoryRepository requires a session")

        filters = [ExecutionHistory.job_id == job_id]
        if group_ids and len(group_ids) > 0:
            filters.append(ExecutionHistory.group_id.in_(group_ids))

        stmt = select(
            ExecutionHistory.id,
            ExecutionHistory.job_id,
            ExecutionHistory.group_id,
            ExecutionHistory.status,
            ExecutionHistory.run_name,
            ExecutionHistory.error,
            ExecutionHistory.created_at,
            ExecutionHistory.completed_at,
            ExecutionHistory.execution_type,
            ExecutionHistory.trigger_type,
            ExecutionHistory.mlflow_trace_id,
            ExecutionHistory.mlflow_experiment_name,
            ExecutionHistory.mlflow_evaluation_run_id,
        ).where(*filters)
        result = await self.session.execute(stmt)
        return result.first()

    async def find_by_id(self, execution_id: int) -> Optional[ExecutionHistory]:
        """
        Find execution by ID.

        Args:
            execution_id: ID of the execution

        Returns:
            ExecutionHistory object if found, None otherwise
        """
        if not self.session:
            raise RuntimeError("ExecutionHistoryRepository requires a session")
        # Use existing session
        return await self._get_execution_by_id_internal(self.session, execution_id)

    async def check_execution_exists(
        self, execution_id: int, group_ids: Optional[List[str]] = None
    ) -> bool:
        """
        Check if an execution exists, scoped to the given groups.

        Args:
            execution_id: ID of the execution
            group_ids: List of group IDs for tenant filtering. When provided,
                the execution only "exists" if it belongs to one of these groups,
                preventing cross-tenant existence probing.

        Returns:
            True if exists (within the given groups), False otherwise
        """
        if not self.session:
            raise RuntimeError("ExecutionHistoryRepository requires a session")
        filters = [ExecutionHistory.id == execution_id]
        if group_ids and len(group_ids) > 0:
            filters.append(ExecutionHistory.group_id.in_(group_ids))
        stmt = select(func.count()).select_from(ExecutionHistory).where(*filters)
        result = await self.session.execute(stmt)
        count = result.scalar() or 0
        return count > 0

    async def update_mlflow_evaluation_run_id(
        self, job_id: str, evaluation_run_id: str
    ) -> bool:
        """
        Update the MLflow evaluation run ID for an execution.

        Args:
            job_id: Job ID of the execution
            evaluation_run_id: MLflow evaluation run ID to set

        Returns:
            True if successful, False otherwise
        """
        if not self.session:
            raise RuntimeError("ExecutionHistoryRepository requires a session")

        import logging

        logger = logging.getLogger(__name__)

        try:
            # Find the execution by job_id
            stmt = select(ExecutionHistory).where(ExecutionHistory.job_id == job_id)
            result = await self.session.execute(stmt)
            execution = result.scalar_one_or_none()

            if not execution:
                logger.warning(f"No execution found with job_id: {job_id}")
                return False

            # Update the MLflow evaluation run ID
            execution.mlflow_evaluation_run_id = evaluation_run_id

            # Flush changes to database
            await self.session.flush()
            logger.info(
                f"Successfully updated MLflow evaluation run ID for job_id: {job_id}"
            )
            return True

        except Exception as e:
            logger.error(
                f"Error updating MLflow evaluation run ID for job_id {job_id}: {str(e)}",
                exc_info=True,
            )
            return False

    async def update_execution_result(
        self,
        job_id: str,
        result_data: dict,
        group_ids: Optional[list[str]] = None,
        gate_stamp: Optional[Dict[str, object]] = None,
    ) -> bool:
        """
        Update the result field for an execution identified by job_id.

        The edits are stored on this run's own row and nowhere else; a reader
        finds them by the run's job_id and group.

        Args:
            job_id: Job ID of the execution
            result_data: New result data to store
            group_ids: Optional list of group IDs for tenant filtering
            gate_stamp: The approval an ``edited_config`` save was made under,
                stored beside it as ``edited_config_gate`` (cleared when None),
                so only that gate replays it on resume

        Returns:
            True if successful, False if execution not found
        """
        if not self.session:
            raise RuntimeError("ExecutionHistoryRepository requires a session")

        try:
            filters = [ExecutionHistory.job_id == job_id]
            if group_ids and len(group_ids) > 0:
                filters.append(ExecutionHistory.group_id.in_(group_ids))

            stmt = select(ExecutionHistory).where(*filters)
            result = await self.session.execute(stmt)
            execution = result.scalar_one_or_none()

            if not execution:
                logger.warning(f"No execution found with job_id: {job_id}")
                return False

            # Detect the type of result being saved so we use a dedicated
            # checkpoint_data key and never collide with other tools.
            is_ucmv = (
                isinstance(result_data, dict)
                and "yaml" in result_data
                and "sql" in result_data
            )
            is_config = isinstance(result_data, dict) and "join_key_map" in result_data

            # A new dict: mutating the loaded one in place does not register as
            # a change on a JSON column, so a run that already held a checkpoint
            # record silently kept none of the edits.
            checkpoint_data = dict(execution.checkpoint_data or {})

            if is_ucmv:
                # UCMV Generator edit: use a dedicated key so Config Generator
                # saves (which also use edited_config) never overwrite it.
                checkpoint_data["ucmv_yaml_edits"] = result_data
                logger.info(
                    "Saved UCMV yaml edits to checkpoint_data.ucmv_yaml_edits for job_id: %s",
                    job_id,
                )
            else:
                # Config Generator (join_key_map) or generic edit, e.g. Genie config.
                checkpoint_data["edited_config"] = result_data
                if gate_stamp:
                    checkpoint_data["edited_config_gate"] = dict(gate_stamp)
                else:
                    checkpoint_data.pop("edited_config_gate", None)
                logger.info(
                    "Saved %s edits to checkpoint_data.edited_config for job_id: %s",
                    "config" if is_config else "result",
                    job_id,
                )

            execution.checkpoint_data = checkpoint_data
            await self.session.flush()
            logger.info(f"Saved edited result for job_id: {job_id}")
            return True

        except Exception as e:
            logger.error(
                f"Error updating result for job_id {job_id}: {str(e)}",
                exc_info=True,
            )
            return False

    async def get_task_statuses_by_job_id(self, job_id: str) -> List[TaskStatus]:
        """All TaskStatus rows for a job.

        Used by the status-detail endpoint to compute task-progress counters
        while a run is RUNNING/STOPPING. ``taskstatus.job_id`` FKs to
        ``executionhistory.job_id``, so this table belongs to this repository
        even though the caller is interested in progress, not history rows.
        """
        result = await self.session.execute(
            select(TaskStatus).where(TaskStatus.job_id == job_id)
        )
        return list(result.scalars().all())

    async def get_job_ids_by_statuses(self, statuses: List[str]) -> List[str]:
        """Job ids currently in any of the given statuses, unfiltered by group.

        Shared by two system-level background sweeps rather than tenant
        requests: zombie-job recovery (looking for stuck RUNNING jobs) and the
        trace SSE poller (finding jobs to watch when only the global stream
        has listeners). Neither runs on behalf of one tenant, so there is no
        group scoping here — callers must not expose this beyond that context.
        """
        result = await self.session.execute(
            select(ExecutionHistory.job_id).where(ExecutionHistory.status.in_(statuses))
        )
        return [row[0] for row in result.fetchall() if row[0]]

    async def get_by_id_and_type(
        self, execution_id: int, execution_type: str
    ) -> Optional[ExecutionHistory]:
        """Single execution row scoped by both PK and execution_type.

        The three execution paths (agent/crew/flow) share this table; the
        flow-builder service filters on execution_type as well as id so it
        never picks up a row created under a different path.
        """
        stmt = select(ExecutionHistory).where(
            ExecutionHistory.id == execution_id,
            ExecutionHistory.execution_type == execution_type,
        )
        result = await self.session.execute(stmt)
        return result.scalar_one_or_none()

    async def get_by_job_id_and_type(
        self, job_id: str, execution_type: str
    ) -> Optional[ExecutionHistory]:
        """Same lookup as ``get_execution_by_job_id`` but also scoped to execution_type."""
        stmt = select(ExecutionHistory).where(
            ExecutionHistory.job_id == job_id,
            ExecutionHistory.execution_type == execution_type,
        )
        result = await self.session.execute(stmt)
        return result.scalar_one_or_none()

    async def get_by_flow_id_and_type(
        self, flow_id: Union[UUID, str], execution_type: str
    ) -> List[ExecutionHistory]:
        """All executions for one flow, newest first, scoped to execution_type."""
        stmt = (
            select(ExecutionHistory)
            .where(
                ExecutionHistory.flow_id == flow_id,
                ExecutionHistory.execution_type == execution_type,
            )
            .order_by(ExecutionHistory.created_at.desc())
        )
        result = await self.session.execute(stmt)
        return list(result.scalars().all())

    async def mark_stopping(
        self, job_id: str, reason: Optional[str], requested_by: Optional[str]
    ) -> None:
        """Flip an execution to STOPPING and record who asked and why.

        A bulk UPDATE rather than select-then-mutate: ``stop_execution`` races
        the subprocess that owns this row while it attempts to terminate it,
        so the write stays as narrow as possible instead of loading the ORM
        object into this session too.
        """
        await self.session.execute(
            update(ExecutionHistory)
            .where(ExecutionHistory.job_id == job_id)
            .values(
                status=ExecutionStatus.STOPPING.value,
                is_stopping=True,
                stop_reason=reason,
                stop_requested_by=requested_by,
            )
        )

    async def mark_stopped(self, job_id: str, partial_results: Optional[Any]) -> None:
        """Final transition to STOPPED once termination has been attempted."""
        await self.session.execute(
            update(ExecutionHistory)
            .where(ExecutionHistory.job_id == job_id)
            .values(
                status=ExecutionStatus.STOPPED.value,
                is_stopping=False,
                stopped_at=datetime.utcnow(),
                partial_results=partial_results,
            )
        )

    async def mark_stop_failed(self, job_id: str, error_message: str) -> None:
        """Clear is_stopping and record the error when a stop attempt itself
        raises, so the row doesn't get stuck showing "stopping" forever."""
        await self.session.execute(
            update(ExecutionHistory)
            .where(ExecutionHistory.job_id == job_id)
            .values(is_stopping=False, error=error_message)
        )
