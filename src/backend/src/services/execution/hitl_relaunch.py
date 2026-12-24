"""Relaunch a flow run after an HITL gate was decided (approve or retry).

HITL is a capability that tool approval, guardrails and flow gates all use, so
``services/hitl`` must not import the execution launcher. The relaunch is
orchestration over the launcher, so it lives here, in execution, and the HITL
service receives an instance from its caller (see ``HITLRelaunchPort``).
"""

import logging
from typing import Optional

from sqlalchemy.ext.asyncio import AsyncSession

from src.models.execution_status import ExecutionStatus
from src.models.hitl_approval import HITLApproval
from src.services.execution.run_records import RunRecordService
from src.services.execution.stored_inputs import strip_run_credentials
from src.services.flow_builder.conversation.interrupt import (
    APPROVAL_CONFIG_KEY,
    approval_payload,
)

logger = logging.getLogger(__name__)


class HITLRelauncher:
    """Relaunches a paused flow run on the approver's or reviewer's token."""

    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def _update_execution_status(
        self, execution_id: str, status: str, message: Optional[str] = None
    ) -> None:
        """Update execution status through the owning status service."""
        from src.services.execution.status import ExecutionStatusService

        await ExecutionStatusService.update_status(
            job_id=execution_id,
            status=status,
            message=message or "",
            session=self.session,
        )

    async def resume_flow_execution(
        self, approval: HITLApproval, user_token: Optional[str] = None
    ) -> bool:
        """
        Resume flow execution after approval.

        Args:
            approval: The approved HITLApproval
            user_token: User's access token for OBO authentication

        Returns:
            True if execution was resumed successfully
        """
        try:
            import asyncio

            from src.services.execution.kasal_service import KasalExecutionService
            from src.services.execution.status import ExecutionStatusService
            from src.utils.user_context import GroupContext

            # Get execution record — run records are RunRecordService's domain.
            execution = await RunRecordService(self.session).get_run_by_job_id(
                approval.execution_id
            )

            if not execution:
                logger.error("Execution %s not found for resume", approval.execution_id)
                return False

            # Update execution status to RUNNING
            await self._update_execution_status(
                execution_id=approval.execution_id, status=ExecutionStatus.RUNNING.value
            )

            # The original flow configuration, minus any credential an older row
            # still stores: the resume runs on the approver's token below.
            original_inputs = strip_run_credentials(execution.inputs or {})
            flow_id = (
                str(execution.flow_id)
                if execution.flow_id
                else original_inputs.get("flow_id")
            )
            flow_uuid = execution.flow_uuid  # CrewAI's state.id for @persist

            # Build the resume configuration
            # We resume from the crew AFTER the HITL gate (crew_sequence + 1)
            # approval.crew_sequence is the crew that COMPLETED before the gate
            # resume_from_crew_sequence should be the FIRST crew TO RUN (which is crew_sequence + 1)
            resume_config = {
                **original_inputs,
                "resume_from_flow_uuid": flow_uuid,
                "resume_from_execution_id": approval.execution_id,
                "resume_from_crew_sequence": approval.crew_sequence
                + 1,  # Skip completed crew, start from next
                # What the approver decided, so the resumed flow can branch on
                # it. Without this the gate could ask a question whose answer
                # reached the database and went no further.
                APPROVAL_CONFIG_KEY: approval_payload(approval),
            }

            logger.info(
                "🚀 Resuming flow execution %s after HITL approval, flow_uuid=%s, "
                "crew %s completed, resuming from crew sequence %s",
                approval.execution_id,
                flow_uuid,
                approval.crew_sequence,
                approval.crew_sequence + 1,
            )

            # Create group context for the resume with user's token for OBO auth
            group_context = GroupContext(
                group_ids=[approval.group_id],
                group_email=approval.responded_by,
                access_token=user_token,  # Pass user's token for OBO authentication
            )

            # Trigger the flow execution asynchronously in a background task
            # This ensures we don't block the approval response
            async def _trigger_resume() -> None:
                try:
                    crewai_service = KasalExecutionService()
                    result = await crewai_service.run_flow_execution(
                        flow_id=flow_id,
                        nodes=original_inputs.get("nodes"),
                        edges=original_inputs.get("edges"),
                        job_id=approval.execution_id,  # Reuse the same job_id
                        config=resume_config,
                        group_context=group_context,
                    )
                    logger.info(
                        "✅ Flow resume completed for %s: %s",
                        approval.execution_id,
                        result.get("status", "unknown"),
                    )
                except Exception as e:
                    logger.error(
                        "❌ Flow resume failed for %s: %s",
                        approval.execution_id,
                        e,
                        exc_info=True,
                    )
                    # Update status to FAILED
                    await ExecutionStatusService.update_status(
                        job_id=approval.execution_id,
                        status=ExecutionStatus.FAILED.value,
                        message=f"Resume failed after HITL approval: {str(e)}",
                    )

            # Create the background task
            asyncio.create_task(_trigger_resume())

            return True

        except Exception as e:
            logger.exception("Error resuming flow execution: %s", e)
            return False

    async def retry_previous_crew(
        self, approval: HITLApproval, user_token: Optional[str] = None
    ) -> bool:
        """
        Retry the previous crew after rejection with retry action.

        Args:
            approval: The rejected HITLApproval with retry action
            user_token: The reviewer's access token for OBO authentication

        Returns:
            True if retry was initiated successfully
        """
        try:
            import asyncio

            from src.services.execution.kasal_service import KasalExecutionService
            from src.services.execution.status import ExecutionStatusService
            from src.utils.user_context import GroupContext

            # Get execution record — run records are RunRecordService's domain.
            execution = await RunRecordService(self.session).get_run_by_job_id(
                approval.execution_id
            )

            if not execution:
                logger.error("Execution %s not found for retry", approval.execution_id)
                return False

            # Update execution status to RUNNING
            await self._update_execution_status(
                execution_id=approval.execution_id, status=ExecutionStatus.RUNNING.value
            )

            # The original flow configuration, minus any credential an older row
            # still stores: the retry runs on the reviewer's token below.
            original_inputs = strip_run_credentials(execution.inputs or {})
            flow_id = (
                str(execution.flow_id)
                if execution.flow_id
                else original_inputs.get("flow_id")
            )
            flow_uuid = execution.flow_uuid  # CrewAI's state.id for @persist

            # Build the retry configuration
            # For retry, we re-run from the SAME crew sequence (not +1)
            # The resume point is the first crew to RUN (one-based).
            retry_from_sequence = approval.crew_sequence
            retry_config = {
                **original_inputs,
                "resume_from_flow_uuid": flow_uuid,
                "resume_from_execution_id": approval.execution_id,
                "resume_from_crew_sequence": retry_from_sequence,  # Re-run the same crew
                "review_feedback": {
                    "method": approval.previous_crew_name,
                    "reason": approval.rejection_reason,
                },
            }

            logger.info(
                "🔄 Retrying flow execution %s after HITL rejection, flow_uuid=%s, "
                "re-running from crew sequence %s",
                approval.execution_id,
                flow_uuid,
                approval.crew_sequence,
            )

            # Create group context for the retry, with the reviewer's token for OBO
            group_context = GroupContext(
                group_ids=[approval.group_id],
                group_email=approval.responded_by,
                access_token=user_token,
            )

            # Trigger the flow execution asynchronously in a background task
            async def _trigger_retry() -> None:
                try:
                    crewai_service = KasalExecutionService()
                    result = await crewai_service.run_flow_execution(
                        flow_id=flow_id,
                        nodes=original_inputs.get("nodes"),
                        edges=original_inputs.get("edges"),
                        job_id=approval.execution_id,  # Reuse the same job_id
                        config=retry_config,
                        group_context=group_context,
                    )
                    logger.info(
                        "✅ Flow retry completed for %s: %s",
                        approval.execution_id,
                        result.get("status", "unknown"),
                    )
                except Exception as e:
                    logger.error(
                        "❌ Flow retry failed for %s: %s",
                        approval.execution_id,
                        e,
                        exc_info=True,
                    )
                    # Update status to FAILED
                    await ExecutionStatusService.update_status(
                        job_id=approval.execution_id,
                        status=ExecutionStatus.FAILED.value,
                        message=f"Retry failed after HITL rejection: {str(e)}",
                    )

            # Create the background task
            asyncio.create_task(_trigger_retry())

            return True

        except Exception as e:
            logger.exception("Error retrying previous crew: %s", e)
            return False
