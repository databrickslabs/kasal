"""The checkpoint columns of a run: ``flow_uuid``, ``checkpoint_status``,
``checkpoint_method`` and ``checkpoint_data``.

Reading the stored record and deciding what it means — which key holds the
resume record, its version, how to migrate an old one — belongs to
``services/execution/checkpointing``; this layer stores and returns the column
as it is.
"""

import enum
import logging
from typing import Dict, List, Mapping, Optional, Union
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.future import select

from src.models.execution_history import ExecutionHistory

logger = logging.getLogger(__name__)


class _Unset(enum.Enum):
    """The default of an argument that leaves its column alone.

    None is a meaningful value on these partial updates (set the column to
    NULL), so "not given" needs a value of its own.
    """

    LEAVE_ALONE = enum.auto()


_UNSET = _Unset.LEAVE_ALONE


class ExecutionCheckpoints:
    """Checkpoint reads and writes for ``ExecutionHistoryRepository``."""

    session: AsyncSession

    async def get_checkpoints_for_flow(
        self,
        flow_id: Union[str, UUID],
        group_id: Optional[str] = None,
        status_filter: Optional[str] = "active",
    ) -> List[ExecutionHistory]:
        """
        Get available checkpoints for a specific flow.

        Args:
            flow_id: UUID of the flow to get checkpoints for
            group_id: Group ID for filtering (multi-tenant isolation)
            status_filter: Filter by checkpoint status ('active', 'resumed', 'expired', or None for all)

        Returns:
            List of ExecutionHistory records with checkpoint information
        """
        if not self.session:
            raise RuntimeError("ExecutionHistoryRepository requires a session")

        try:
            # Build filters - must have flow_uuid (checkpoint enabled) and match flow_id
            filters = [
                ExecutionHistory.flow_id == flow_id,
                ExecutionHistory.flow_uuid.isnot(
                    None
                ),  # Only executions with checkpoints
            ]

            # Add group filtering for multi-tenant isolation
            if group_id:
                filters.append(ExecutionHistory.group_id == group_id)

            # Add status filter if provided
            if status_filter:
                filters.append(ExecutionHistory.checkpoint_status == status_filter)

            logger.info(
                "🔍 Checkpoint query for flow_id=%s, group_id=%s, status_filter=%s",
                flow_id,
                group_id,
                status_filter,
            )

            # Query for checkpoints ordered by most recent
            stmt = (
                select(ExecutionHistory)
                .where(*filters)
                .order_by(ExecutionHistory.created_at.desc())
            )
            result = await self.session.execute(stmt)
            checkpoints = result.scalars().all()

            logger.info(
                "📊 Found %s checkpoints for flow %s", len(checkpoints), flow_id
            )
            if len(checkpoints) == 0:
                await self._log_flow_executions(flow_id)

            return list(checkpoints)

        except Exception as e:
            logger.error(
                "Error getting checkpoints for flow %s: %s", flow_id, e, exc_info=True
            )
            raise

    async def _log_flow_executions(self, flow_id: Union[str, UUID]) -> None:
        """Debug aid for an empty checkpoint list: what runs the flow has at all."""
        debug_result = await self.session.execute(
            select(ExecutionHistory).where(ExecutionHistory.flow_id == flow_id)
        )
        all_executions = debug_result.scalars().all()
        logger.info("   Total executions for flow: %s", len(all_executions))
        for ex in all_executions[:5]:  # Log first 5
            logger.info(
                "   - Execution %s: flow_uuid=%s, checkpoint_status=%s, status=%s",
                ex.id,
                ex.flow_uuid,
                ex.checkpoint_status,
                ex.status,
            )

    async def update_checkpoint_status(
        self, execution_id: int, status: str, group_id: Optional[str] = None
    ) -> bool:
        """
        Update the checkpoint status for an execution.

        Args:
            execution_id: ID of the execution to update
            status: New checkpoint status ('active', 'resumed', 'expired')
            group_id: Group ID for filtering (multi-tenant isolation)

        Returns:
            True if successful, False if execution not found
        """
        if not self.session:
            raise RuntimeError("ExecutionHistoryRepository requires a session")

        try:
            # Build filters
            filters = [ExecutionHistory.id == execution_id]
            if group_id:
                filters.append(ExecutionHistory.group_id == group_id)

            # Find the execution
            stmt = select(ExecutionHistory).where(*filters)
            result = await self.session.execute(stmt)
            execution = result.scalar_one_or_none()

            if not execution:
                logger.warning("No execution found with id: %s", execution_id)
                return False

            # Update the checkpoint status
            execution.checkpoint_status = status

            # Flush changes to database
            await self.session.flush()
            logger.info(
                "Updated checkpoint status to '%s' for execution %s",
                status,
                execution_id,
            )
            return True

        except Exception as e:
            logger.error(
                "Error updating checkpoint status for execution %s: %s",
                execution_id,
                e,
                exc_info=True,
            )
            return False

    async def set_checkpoint_info(
        self,
        execution_id: int,
        flow_uuid: str,
        checkpoint_status: str = "active",
        checkpoint_method: Optional[str] = None,
    ) -> bool:
        """
        Set checkpoint information for an execution.

        Called when a flow execution with checkpoint enabled completes or checkpoints.

        Args:
            execution_id: ID of the execution
            flow_uuid: CrewAI state.id for resuming the flow
            checkpoint_status: Initial status (default: 'active')
            checkpoint_method: Name of the last checkpointed method

        Returns:
            True if successful, False if execution not found
        """
        if not self.session:
            raise RuntimeError("ExecutionHistoryRepository requires a session")

        try:
            logger.info(
                "✏️ set_checkpoint_info called: execution_id=%s, flow_uuid=%s, status=%s",
                execution_id,
                flow_uuid,
                checkpoint_status,
            )

            # Find the execution
            stmt = select(ExecutionHistory).where(ExecutionHistory.id == execution_id)
            result = await self.session.execute(stmt)
            execution = result.scalar_one_or_none()

            if not execution:
                logger.warning("❌ No execution found with id: %s", execution_id)
                return False

            logger.info(
                "   Found execution %s: flow_id=%s, current flow_uuid=%s, current checkpoint_status=%s",
                execution_id,
                execution.flow_id,
                execution.flow_uuid,
                execution.checkpoint_status,
            )

            # Set checkpoint information
            execution.flow_uuid = flow_uuid
            execution.checkpoint_status = checkpoint_status
            execution.checkpoint_method = checkpoint_method

            # Flush changes to database
            await self.session.flush()
            logger.info(
                "✅ Set checkpoint info for execution %s: flow_uuid=%s, status=%s, method=%s",
                execution_id,
                flow_uuid,
                checkpoint_status,
                checkpoint_method,
            )
            return True

        except Exception as e:
            logger.error(
                "Error setting checkpoint info for execution %s: %s",
                execution_id,
                e,
                exc_info=True,
            )
            return False

    async def get_checkpoint_data(
        self, job_id: str, group_ids: Optional[List[str]] = None
    ) -> Optional[Dict[str, object]]:
        """
        Get the raw checkpoint_data column for an execution (group-scoped).

        Returns the column as stored. Interpreting it — which key holds the
        resume record, what version it is, how to migrate an old one — belongs
        to services/execution/checkpointing/schema.py; this layer must not
        import it, so it does not parse what it returns.

        Args:
            job_id: Job ID of the execution
            group_ids: Group IDs for tenant isolation

        Returns:
            The checkpoint_data dict, or None if absent
        """
        try:
            filters = [ExecutionHistory.job_id == job_id]
            # None = trusted system caller; [] = empty tenant, which matches nothing.
            if group_ids is not None:
                filters.append(ExecutionHistory.group_id.in_(group_ids))
            result = await self.session.execute(
                select(ExecutionHistory).where(*filters)
            )
            execution = result.scalar_one_or_none()

            if not execution:
                return None
            checkpoint: Optional[Dict[str, object]] = execution.checkpoint_data
            return checkpoint

        except Exception as e:
            logger.error(
                "Error getting checkpoint data for job %s: %s", job_id, e, exc_info=True
            )
            return None

    async def set_checkpoint_status(
        self,
        job_id: str,
        status: Optional[str],
        group_ids: Optional[List[str]] = None,
    ) -> bool:
        """
        Move an execution's checkpoint_status, addressed by job_id.

        The flow path's update_checkpoint_status() takes the integer primary
        key; the unified checkpoint API addresses executions by job_id like
        every other /executions route, so both exist.

        Args:
            job_id: Job ID of the execution
            status: New lifecycle status, or None to clear it
            group_ids: Group IDs for tenant isolation

        Returns:
            True if updated, False if not found or on error
        """
        try:
            filters = [ExecutionHistory.job_id == job_id]
            # None = trusted system caller; [] = empty tenant, which matches nothing.
            if group_ids is not None:
                filters.append(ExecutionHistory.group_id.in_(group_ids))

            result = await self.session.execute(
                select(ExecutionHistory).where(*filters)
            )
            execution = result.scalar_one_or_none()

            if not execution:
                logger.warning("Execution not found for job_id: %s", job_id)
                return False

            execution.checkpoint_status = status
            await self.session.flush()
            return True

        except Exception as e:
            logger.error(
                "Error setting checkpoint status for job %s: %s",
                job_id,
                e,
                exc_info=True,
            )
            return False

    async def set_checkpoint_data(
        self,
        job_id: str,
        checkpoint_data: Optional[Mapping[str, object]],
        checkpoint_status: Union[str, None, _Unset] = _UNSET,
    ) -> bool:
        """
        Replace the checkpoint_data column, and optionally the status with it.

        The caller passes the FULL column value it wants stored (the
        checkpointing store merges the record into the existing keys before
        calling this), so sibling keys — HITL edited_config, ucmv_yaml_edits —
        survive only because the caller carried them over. That is deliberate:
        a repository that merged would need to know which key is the record.

        Called from the crew and flow SUBPROCESSES as units complete;
        fail-open, since a checkpoint write must never fail the run.

        Args:
            job_id: Job ID of the execution
            checkpoint_data: The complete column value (None clears it)
            checkpoint_status: New lifecycle status; omit to leave unchanged,
                pass None to clear it

        Returns:
            True if successful, False otherwise
        """
        try:
            result = await self.session.execute(
                select(ExecutionHistory).where(ExecutionHistory.job_id == job_id)
            )
            execution = result.scalar_one_or_none()

            if not execution:
                logger.warning("Execution not found for job_id: %s", job_id)
                return False

            # A new dict, not the mutated original — reassigning the same object
            # would not register as a change on a JSON column.
            execution.checkpoint_data = (
                dict(checkpoint_data) if checkpoint_data else None
            )
            if not isinstance(checkpoint_status, _Unset):
                execution.checkpoint_status = checkpoint_status

            await self.session.flush()
            return True

        except Exception as e:
            logger.error(
                "Error setting checkpoint data for job %s: %s",
                job_id,
                e,
                exc_info=True,
            )
            return False
