"""
Service for Human in the Loop (HITL) operations.

This module provides the core business logic for HITL approval management,
including creating approval requests, processing approvals/rejections,
handling timeouts, and triggering flow resume.
"""

import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Protocol, Union, cast

from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from src.models.execution_status import ExecutionStatus
from src.models.hitl_approval import HITLApproval, HITLApprovalStatus
from src.repositories.hitl_repository import (
    HITLApprovalRepository,
    HITLWebhookRepository,
)
from src.schemas.hitl import (
    ExecutionHITLStatus,
    HITLActionResponse,
    HITLApprovalListResponse,
    HITLApprovalResponse,
    HITLApprovalStatusEnum,
    HITLRejectionActionEnum,
)
from src.services.hitl.boot import BOOT_ID_KEY, current_boot_id
from src.services.hitl.expiry import IN_RUN_GATE_KINDS, GateExpiry, is_in_run_gate

logger = logging.getLogger(__name__)


class HITLRelaunchPort(Protocol):
    """How approve and reject relaunch a paused flow run.

    The caller passes the implementation (``execution.hitl_relaunch.HITLRelauncher``)
    on every call. It is required, not defaulted: a caller that forgot it fails
    loudly instead of approving a gate whose run never resumes.
    """

    async def resume_flow_execution(
        self, approval: HITLApproval, user_token: Optional[str] = None
    ) -> bool: ...

    async def retry_previous_crew(
        self, approval: HITLApproval, user_token: Optional[str] = None
    ) -> bool: ...


class HITLServiceError(Exception):
    """Base exception for HITL service errors."""

    pass


class HITLApprovalNotFoundError(HITLServiceError):
    """Raised when an HITL approval is not found."""

    pass


class HITLApprovalAlreadyProcessedError(HITLServiceError):
    """Raised when trying to process an already processed approval."""

    pass


class HITLApprovalExpiredError(HITLServiceError):
    """Raised when trying to process an expired approval."""

    pass


class HITLPermissionDeniedError(HITLServiceError):
    """Raised when user is not allowed to approve/reject."""

    pass


class HITLApprovalValidationError(HITLServiceError):
    """The requested decision does not satisfy the gate policy."""


def _already_decided(approval_id: int) -> HITLApprovalAlreadyProcessedError:
    return HITLApprovalAlreadyProcessedError(
        f"Approval {approval_id} was already decided by another response"
    )


def _summary(a: HITLApproval, include_snapshot: bool = True) -> HITLApprovalResponse:
    """An approval as the list and status reads return it.

    Without ``previous_crew_output``: those reads are polled to detect gates,
    and shipping a ~1 MB output on each made the config-gen gate slow to open.
    The flags say it exists; GET /approvals/{id} serves it when rendered.
    """
    return HITLApprovalResponse(
        id=a.id,
        execution_id=a.execution_id,
        flow_id=a.flow_id,
        gate_node_id=a.gate_node_id,
        crew_sequence=a.crew_sequence,
        status=HITLApprovalStatusEnum(a.status),
        gate_config=a.gate_config,
        previous_crew_name=a.previous_crew_name,
        previous_crew_output=None,
        has_previous_crew_output=bool(a.previous_crew_output),
        previous_crew_output_size=(
            len(a.previous_crew_output) if a.previous_crew_output else None
        ),
        flow_state_snapshot=a.flow_state_snapshot if include_snapshot else None,
        responded_by=a.responded_by,
        responded_at=a.responded_at,
        approval_comment=a.approval_comment,
        rejection_reason=a.rejection_reason,
        rejection_action=(
            HITLRejectionActionEnum(a.rejection_action) if a.rejection_action else None
        ),
        expires_at=a.expires_at,
        is_expired=a.is_expired,
        created_at=a.created_at,
        group_id=a.group_id,
    )


class HITLService:
    """Service for Human in the Loop approval operations."""

    def __init__(
        self,
        session: AsyncSession,
        approval_repository: Optional[HITLApprovalRepository] = None,
        webhook_repository: Optional[HITLWebhookRepository] = None,
    ):
        """
        Initialize the service with session and repositories.

        Args:
            session: Database session from FastAPI DI
            approval_repository: Optional repository instance (for testing)
            webhook_repository: Optional webhook repository instance (for testing)
        """
        self.session = session
        self.approval_repo = approval_repository or HITLApprovalRepository(session)
        self.webhook_repo = webhook_repository or HITLWebhookRepository(session)

    async def create_approval_request(
        self,
        execution_id: str,
        flow_id: str,
        gate_node_id: str,
        crew_sequence: int,
        gate_config: Dict[str, Any],
        group_id: str,
        previous_crew_name: Optional[str] = None,
        previous_crew_output: Optional[str] = None,
        flow_state_snapshot: Optional[Dict[str, Any]] = None,
    ) -> HITLApproval:
        """
        Create a new HITL approval request when flow hits a gate.

        This method is called by the flow execution engine when an HITL gate
        is reached. It creates an approval record, updates execution status,
        and triggers webhook notifications.

        Args:
            execution_id: Job ID of the execution
            flow_id: ID of the flow being executed
            gate_node_id: ID of the HITL gate node
            crew_sequence: Sequence number of the crew that completed before gate
            gate_config: Gate configuration dict
            group_id: Group ID for multi-tenant isolation
            previous_crew_name: Name of the crew that completed before gate
            previous_crew_output: Output from previous crew for review
            flow_state_snapshot: State of the flow at the gate point

        Returns:
            Created HITLApproval record
        """
        try:
            if gate_config.get("kind") in IN_RUN_GATE_KINDS:
                # Which server's worker is blocked on it, so a restart can tell
                # its own abandoned gates from another deployment's live ones.
                gate_config = {**gate_config, BOOT_ID_KEY: current_boot_id()}

            # Calculate expiration
            timeout_seconds = gate_config.get("timeout_seconds", 3600)
            expires_at = datetime.now(timezone.utc) + timedelta(seconds=timeout_seconds)

            # Create approval record
            approval = HITLApproval(
                execution_id=execution_id,
                flow_id=flow_id,
                gate_node_id=gate_node_id,
                crew_sequence=crew_sequence,
                status=HITLApprovalStatus.PENDING,
                gate_config=gate_config,
                previous_crew_name=previous_crew_name,
                previous_crew_output=previous_crew_output,
                flow_state_snapshot=flow_state_snapshot or {},
                expires_at=expires_at,
                group_id=group_id,
            )

            created_approval = await self.approval_repo.create(approval)

            # Update execution status to WAITING_FOR_APPROVAL
            await self._update_execution_status(
                execution_id=execution_id,
                status=ExecutionStatus.WAITING_FOR_APPROVAL.value,
                message=f"Waiting for approval at gate: {gate_node_id}",
            )

            logger.info(
                f"Created HITL approval {created_approval.id} for execution {execution_id} "
                f"at gate {gate_node_id}, expires at {expires_at}"
            )

            return created_approval

        except SQLAlchemyError as e:
            logger.error(f"Database error creating HITL approval: {str(e)}")
            raise HITLServiceError(
                f"Failed to create approval request: {str(e)}"
            ) from e

    async def approve(
        self,
        approval_id: int,
        approved_by: str,
        group_id: str,
        comment: Optional[str] = None,
        user_token: Optional[str] = None,
        *,
        relauncher: HITLRelaunchPort,
    ) -> HITLActionResponse:
        """
        Approve an HITL gate and resume flow execution.

        Args:
            approval_id: ID of the approval to approve
            approved_by: Email of the user approving
            group_id: Group ID for authorization
            comment: Optional comment with approval
            user_token: User's access token for OBO authentication on resume

        Returns:
            HITLActionResponse with result

        Raises:
            HITLApprovalNotFoundError: If approval not found
            HITLApprovalAlreadyProcessedError: If already processed
            HITLApprovalExpiredError: If approval has expired
            HITLPermissionDeniedError: If user not allowed to approve
        """
        try:
            # Get approval
            approval = await self.approval_repo.get_by_id(approval_id, group_id)
            if not approval:
                raise HITLApprovalNotFoundError(f"Approval {approval_id} not found")

            # Validate status
            if approval.status != HITLApprovalStatus.PENDING:
                raise HITLApprovalAlreadyProcessedError(
                    f"Approval {approval_id} already processed with status: {approval.status}"
                )

            # Check expiration
            if approval.is_expired:
                raise HITLApprovalExpiredError(f"Approval {approval_id} has expired")

            # Check permission
            if not approval.can_be_approved_by(approved_by):
                raise HITLPermissionDeniedError(
                    f"User {approved_by} is not allowed to approve this gate"
                )

            if (
                cast(Dict[str, Any], approval.gate_config or {}).get("require_comment")
                and not (comment or "").strip()
            ):
                raise HITLApprovalValidationError(
                    "A comment is required to approve this request"
                )

            # Recorded only while still pending, so a decision that lost a race
            # resumes nothing.
            if not await self.approval_repo.update_status(
                approval_id=approval_id,
                status=HITLApprovalStatus.APPROVED,
                responded_by=approved_by,
                approval_comment=comment,
            ):
                raise _already_decided(approval_id)

            # Tool-call and task-review gates don't suspend the orchestration —
            # the blocked worker thread polls the row and resumes itself, so
            # there is no flow to relaunch.
            message = "Gate approved successfully"
            if is_in_run_gate(approval):
                execution_resumed = False
            else:
                # Resume flow execution with user's token for OBO auth
                execution_resumed = await relauncher.resume_flow_execution(
                    approval, user_token=user_token
                )
                if not execution_resumed:
                    await self._fail_unresumed(approval, "approved")
                    message = (
                        "Gate approved, but the flow could not be resumed; "
                        "the run was marked failed"
                    )

            logger.info(f"HITL approval {approval_id} approved by {approved_by}")

            return HITLActionResponse(
                success=True,
                approval_id=approval_id,
                status=HITLApprovalStatusEnum.APPROVED,
                message=message,
                execution_resumed=execution_resumed,
            )

        except (
            HITLApprovalNotFoundError,
            HITLApprovalAlreadyProcessedError,
            HITLApprovalExpiredError,
            HITLPermissionDeniedError,
        ):
            raise
        except SQLAlchemyError as e:
            logger.error(f"Database error approving HITL: {str(e)}")
            raise HITLServiceError(f"Failed to approve: {str(e)}") from e

    async def reject(
        self,
        approval_id: int,
        rejected_by: str,
        group_id: str,
        reason: str,
        action: HITLRejectionActionEnum = HITLRejectionActionEnum.REJECT,
        user_token: Optional[str] = None,
        *,
        relauncher: HITLRelaunchPort,
    ) -> HITLActionResponse:
        """
        Reject an HITL gate.

        Args:
            approval_id: ID of the approval to reject
            rejected_by: Email of the user rejecting
            group_id: Group ID for authorization
            reason: Reason for rejection
            action: Action to take (reject = fail flow, retry = re-run previous crew)
            user_token: User's access token for OBO authentication on retry

        Returns:
            HITLActionResponse with result
        """
        try:
            # Get approval
            approval = await self.approval_repo.get_by_id(approval_id, group_id)
            if not approval:
                raise HITLApprovalNotFoundError(f"Approval {approval_id} not found")

            # Validate status
            if approval.status != HITLApprovalStatus.PENDING:
                raise HITLApprovalAlreadyProcessedError(
                    f"Approval {approval_id} already processed with status: {approval.status}"
                )

            # Check expiration
            if approval.is_expired:
                raise HITLApprovalExpiredError(f"Approval {approval_id} has expired")

            # Check permission
            if not approval.can_be_approved_by(rejected_by):
                raise HITLPermissionDeniedError(
                    f"User {rejected_by} is not allowed to reject this gate"
                )

            # Determine new status based on action
            new_status = (
                HITLApprovalStatus.RETRY
                if action == HITLRejectionActionEnum.RETRY
                else HITLApprovalStatus.REJECTED
            )

            if not await self.approval_repo.update_status(
                approval_id=approval_id,
                status=new_status,
                responded_by=rejected_by,
                rejection_reason=reason,
                rejection_action=action.value,
            ):
                raise _already_decided(approval_id)

            # Handle rejection action
            gate_kind = (approval.gate_config or {}).get("kind")
            if gate_kind == "tool_call":
                # Tool-call gate: the run is NOT suspended — the blocked tool
                # call sees the rejected row, returns a denial to the agent,
                # and the run continues. Never fail the execution here.
                execution_resumed = False
                message = "Tool call denied - the agent continues without it"
            elif gate_kind == "task_review":
                # Task-review gate: the blocked task sees the rejection and
                # re-runs itself with the reviewer's feedback.
                execution_resumed = False
                message = "Output rejected - the task retries with your feedback"
            elif action == HITLRejectionActionEnum.RETRY:
                # Retry: Re-run the previous crew
                execution_resumed = await relauncher.retry_previous_crew(
                    approval, user_token=user_token
                )
                message = "Gate rejected - retrying previous crew"
                if not execution_resumed:
                    await self._fail_unresumed(approval, "sent back for a retry")
                    message = (
                        "Gate rejected, but the retry could not be started; "
                        "the run was marked failed"
                    )
            else:
                # Reject: Fail the flow
                await self._fail_execution(approval, reason)
                execution_resumed = False
                message = "Gate rejected - flow execution failed"

            logger.info(
                f"HITL approval {approval_id} rejected by {rejected_by} "
                f"with action {action.value}: {reason}"
            )

            return HITLActionResponse(
                success=True,
                approval_id=approval_id,
                status=HITLApprovalStatusEnum(new_status),
                message=message,
                execution_resumed=execution_resumed,
            )

        except (
            HITLApprovalNotFoundError,
            HITLApprovalAlreadyProcessedError,
            HITLApprovalExpiredError,
            HITLPermissionDeniedError,
        ):
            raise
        except SQLAlchemyError as e:
            logger.error(f"Database error rejecting HITL: {str(e)}")
            raise HITLServiceError(f"Failed to reject: {str(e)}") from e

    async def get_approval(
        self, approval_id: Union[int, str]
    ) -> Optional[HITLApproval]:
        """One approval row by id.

        Callers in other domains — the runtime's tool-approval gate and the
        human-review guardrail — used to build ``HITLApprovalRepository``
        themselves to poll a decision. Approvals are this service's domain.
        They hold the id as a string; the column is an integer, and asyncpg
        rejects a str bound to an integer parameter, so it is coerced here.
        """
        return await self.approval_repo.get_by_id(int(approval_id))

    async def get_approvals_for_execution(
        self, execution_id: str, group_id: Optional[str] = None
    ) -> List[HITLApproval]:
        """Every approval raised during one run, scoped to ``group_id``."""
        return await self.approval_repo.get_all_for_execution(execution_id, group_id)

    async def get_pending_approvals(
        self, group_id: str, limit: int = 50, offset: int = 0
    ) -> HITLApprovalListResponse:
        """
        Get all pending HITL approvals for a group.

        Args:
            group_id: Group ID for filtering
            limit: Maximum number of items
            offset: Number of items to skip

        Returns:
            HITLApprovalListResponse with pending approvals
        """
        try:
            approvals, total = await self.approval_repo.get_pending_for_group(
                group_id=group_id, limit=limit, offset=offset
            )

            items = [_summary(a) for a in approvals]

            return HITLApprovalListResponse(
                items=items, total=total, limit=limit, offset=offset
            )

        except SQLAlchemyError as e:
            logger.error(f"Database error getting pending approvals: {str(e)}")
            raise HITLServiceError(f"Failed to get pending approvals: {str(e)}") from e

    async def get_execution_hitl_status(
        self, execution_id: str, group_id: str, include_snapshot: bool = True
    ) -> ExecutionHITLStatus:
        """
        Get HITL status for an execution.

        Args:
            execution_id: Job ID of the execution
            group_id: Group ID for authorization
            include_snapshot: Keep each approval's flow_state_snapshot. Pollers pass
                False; the snapshot is re-sent on every tick otherwise.

        Returns:
            ExecutionHITLStatus with approval history
        """
        try:
            # Get all approvals for execution
            approvals = await self.approval_repo.get_all_for_execution(
                execution_id=execution_id, group_id=group_id
            )

            # Find pending approval
            pending = next(
                (a for a in approvals if a.status == HITLApprovalStatus.PENDING), None
            )

            approval_responses = [_summary(a, include_snapshot) for a in approvals]

            pending_response = next(
                (
                    r
                    for r in approval_responses
                    if r.status == HITLApprovalStatusEnum.PENDING
                ),
                None,
            )

            # Count passed gates
            gates_passed = sum(
                1 for a in approvals if a.status == HITLApprovalStatus.APPROVED
            )

            return ExecutionHITLStatus(
                execution_id=execution_id,
                has_pending_approval=pending is not None,
                pending_approval=pending_response,
                approval_history=approval_responses,
                total_gates_passed=gates_passed,
            )

        except SQLAlchemyError as e:
            logger.error(f"Database error getting execution HITL status: {str(e)}")
            raise HITLServiceError(f"Failed to get HITL status: {str(e)}") from e

    async def process_expired_approvals(self) -> List[int]:
        """
        Close every expired gate, and end the runs that only it was holding.

        Called by the background sweep. Which runs are failed, and when, is
        decided by gate kind in ``services/hitl/expiry.py``; a run that already
        finished is never relabelled.

        Returns:
            List of processed approval IDs
        """
        try:
            return await GateExpiry(self.session, self.approval_repo).process_expired()
        except SQLAlchemyError as e:
            logger.error(f"Database error processing expired approvals: {str(e)}")
            raise HITLServiceError(
                f"Failed to process expired approvals: {str(e)}"
            ) from e

    async def reap_abandoned_gates(self, started_before: datetime) -> List[int]:
        """Close in-run gates a previous server process left open; see expiry.py."""
        return await GateExpiry(self.session, self.approval_repo).reap_abandoned(
            started_before
        )

    # =========================================================================
    # Private Methods
    # =========================================================================

    async def _fail_unresumed(self, approval: HITLApproval, decision: str) -> None:
        """A flow gate was decided, but its relaunch never started.

        Left alone the run would sit at WAITING_FOR_APPROVAL with nothing
        pending, which external callers see as a question nobody can answer.
        """
        try:
            await self._update_execution_status(
                execution_id=approval.execution_id,
                status=ExecutionStatus.FAILED.value,
                message=f"HITL gate {decision}, but the flow could not be resumed",
            )
        except Exception:
            logger.exception(
                "Could not mark run %s failed after its resume did not start",
                approval.execution_id,
            )

    async def _update_execution_status(
        self, execution_id: str, status: str, message: Optional[str] = None
    ) -> None:
        """Update execution status in the database.

        Through ExecutionStatusService, which OWNS run status: it used to mutate the
        row via ExecutionHistoryRepository here, duplicating the transition rules
        (terminal-status handling, completed_at, the in-memory cache) that the owning
        service applies.
        """
        from src.services.execution.status import ExecutionStatusService

        await ExecutionStatusService.update_status(
            job_id=execution_id,
            status=status,
            message=message or "",
            session=self.session,
        )

    async def _fail_execution(self, approval: HITLApproval, reason: str) -> None:
        """
        Fail the flow execution.

        Args:
            approval: The HITLApproval that caused the failure
            reason: Reason for failure
        """
        try:
            await self._update_execution_status(
                execution_id=approval.execution_id,
                status=ExecutionStatus.REJECTED.value,
                message=f"HITL gate rejected: {reason}",
            )

            logger.info(
                f"Flow execution {approval.execution_id} failed at gate "
                f"{approval.gate_node_id}: {reason}"
            )

        except Exception as e:
            logger.error(f"Error failing execution: {str(e)}")
