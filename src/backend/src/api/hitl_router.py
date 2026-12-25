"""
HITL (Human in the Loop) API Router.

This module provides API endpoints for managing HITL approvals and webhooks.
"""

import logging
from typing import Annotated

from fastapi import APIRouter, Depends, Query, status

from src.core.exceptions import (
    BadRequestError,
    ConflictError,
    ForbiddenError,
    GoneError,
    KasalError,
    NotFoundError,
)
from src.dependencies.providers import GroupContextDep, SessionDep, require_group_id
from src.schemas.hitl import (
    ExecutionHITLStatus,
    HITLActionResponse,
    HITLApprovalListResponse,
    HITLApprovalResponse,
    HITLApproveRequest,
    HITLRejectRequest,
    HITLWebhookCreate,
    HITLWebhookListResponse,
    HITLWebhookResponse,
    HITLWebhookUpdate,
)
from src.services.execution.hitl_relaunch import HITLRelauncher
from src.services.hitl.service import (
    HITLApprovalAlreadyProcessedError,
    HITLApprovalExpiredError,
    HITLApprovalNotFoundError,
    HITLApprovalValidationError,
    HITLPermissionDeniedError,
    HITLService,
    HITLServiceError,
)
from src.services.hitl.webhook import (
    HITLWebhookNotFoundError,
    HITLWebhookService,
    HITLWebhookServiceError,
)

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/hitl", tags=["Human in the Loop"])

# Keys in a config-gen gate output that are DOWNSTREAM-HANDOFF payloads (injected
# into the next crew by the flow) and are never displayed at the gate UI. They
# make up ~390 KB of an ~810 KB config-gen `previous_crew_output`. The
# `?view=ui` projection strips them from the UI fetch so the browser downloads
# only what it renders. The full blob stays in the DB untouched for the flow.
_UI_STRIP_KEYS = ("measures_json", "mquery_json", "relationships_json")


def _project_output_for_ui(previous_crew_output: str | None) -> str | None:
    """Return previous_crew_output with downstream-handoff arrays removed.

    Only applies to JSON-object outputs (config-gen gate). Non-JSON or
    non-dict outputs (or those without the keys) are returned unchanged — a
    validator gate output (yaml/sql/stats) has none of the strip keys, so it is
    untouched. Fail-open: any parse/shape surprise returns the original string.
    """
    if not previous_crew_output:
        return previous_crew_output
    import json

    try:
        parsed = json.loads(previous_crew_output)
        if not isinstance(parsed, dict):
            return previous_crew_output
        if not any(k in parsed for k in _UI_STRIP_KEYS):
            return previous_crew_output
        for k in _UI_STRIP_KEYS:
            parsed.pop(k, None)
        return json.dumps(parsed, default=str)
    except (ValueError, TypeError):
        return previous_crew_output


# =============================================================================
# Dependency Providers
# =============================================================================


async def get_hitl_service(session: SessionDep) -> HITLService:
    """
    Dependency provider for HITLService.

    Creates service with properly injected session following the pattern:
    Router → Service → Repository → DB

    Args:
        session: Database session from FastAPI DI

    Returns:
        HITLService instance with injected session
    """
    return HITLService(session=session)


async def get_hitl_relauncher(session: SessionDep) -> HITLRelauncher:
    """Relaunches a flow run an approve or retry resumes (see HITLRelauncher).

    Passed into the HITL service per call: the service never imports the
    execution launcher itself.
    """
    return HITLRelauncher(session)


async def get_hitl_webhook_service(session: SessionDep) -> HITLWebhookService:
    """
    Dependency provider for HITLWebhookService.

    Args:
        session: Database session from FastAPI DI

    Returns:
        HITLWebhookService instance with injected session
    """
    return HITLWebhookService(session=session)


# Type aliases for cleaner function signatures
HITLServiceDep = Annotated[HITLService, Depends(get_hitl_service)]
HITLRelauncherDep = Annotated[HITLRelauncher, Depends(get_hitl_relauncher)]
HITLWebhookServiceDep = Annotated[HITLWebhookService, Depends(get_hitl_webhook_service)]


# =============================================================================
# Approval Endpoints
# =============================================================================


@router.get("/pending", response_model=HITLApprovalListResponse)
async def get_pending_approvals(
    service: HITLServiceDep,
    group_context: GroupContextDep,
    limit: int = Query(default=50, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
) -> HITLApprovalListResponse:
    """
    Get all pending HITL approvals for the current user's group.

    Returns a paginated list of approval requests that are waiting for
    human decision.
    """
    try:
        return await service.get_pending_approvals(
            group_id=require_group_id(group_context), limit=limit, offset=offset
        )
    except HITLServiceError as e:
        logger.error(f"Error getting pending approvals: {str(e)}")
        raise KasalError(str(e)) from e


@router.get("/approvals/{approval_id}", response_model=HITLApprovalResponse)
async def get_approval(
    approval_id: int,
    service: HITLServiceDep,
    group_context: GroupContextDep,
    view: Annotated[
        str | None,
        Query(
            description="'ui' strips downstream-handoff arrays from previous_crew_output "
            "to shrink the UI fetch; omit for the full output."
        ),
    ] = None,
) -> HITLApprovalResponse:
    """
    Get a specific HITL approval by ID.

    `view=ui` returns previous_crew_output with the heavy downstream-handoff
    arrays (measures_json/mquery_json/relationships_json) removed — the gate UI
    only renders proposed_config, so this cuts an ~810 KB config-gen output to
    ~300 KB. The full output (default) is still available for anything that needs
    the handoff data; the DB copy the flow injects downstream is never touched.
    """
    try:
        # Get execution status which includes the approval
        approval = await service.approval_repo.get_by_id(
            approval_id, group_context.primary_group_id
        )

        if not approval:
            raise NotFoundError(f"Approval {approval_id} not found")

        from src.schemas.hitl import HITLApprovalStatusEnum, HITLRejectionActionEnum

        _output = approval.previous_crew_output
        if view == "ui":
            _output = _project_output_for_ui(_output)

        return HITLApprovalResponse(
            id=approval.id,
            execution_id=approval.execution_id,
            flow_id=approval.flow_id,
            gate_node_id=approval.gate_node_id,
            crew_sequence=approval.crew_sequence,
            status=HITLApprovalStatusEnum(approval.status),
            gate_config=approval.gate_config,
            previous_crew_name=approval.previous_crew_name,
            previous_crew_output=_output,
            has_previous_crew_output=bool(approval.previous_crew_output),
            previous_crew_output_size=(len(_output) if _output else None),
            flow_state_snapshot=approval.flow_state_snapshot,
            responded_by=approval.responded_by,
            responded_at=approval.responded_at,
            approval_comment=approval.approval_comment,
            rejection_reason=approval.rejection_reason,
            rejection_action=(
                HITLRejectionActionEnum(approval.rejection_action)
                if approval.rejection_action
                else None
            ),
            expires_at=approval.expires_at,
            is_expired=approval.is_expired,
            created_at=approval.created_at,
            group_id=approval.group_id,
        )

    except HITLServiceError as e:
        logger.error(f"Error getting approval {approval_id}: {str(e)}")
        raise KasalError(str(e)) from e


@router.post("/approvals/{approval_id}/approve", response_model=HITLActionResponse)
async def approve_gate(
    approval_id: int,
    request: HITLApproveRequest,
    service: HITLServiceDep,
    relauncher: HITLRelauncherDep,
    group_context: GroupContextDep,
) -> HITLActionResponse:
    """
    Approve an HITL gate and resume flow execution.

    The flow will continue from where it was paused at the gate.
    """
    try:
        result = await service.approve(
            approval_id=approval_id,
            approved_by=group_context.group_email or "unknown",
            group_id=require_group_id(group_context),
            comment=request.comment,
            user_token=group_context.access_token,  # Pass user's token for OBO auth on resume
            relauncher=relauncher,
        )
        return result

    except HITLApprovalNotFoundError as e:
        raise NotFoundError(str(e)) from e
    except HITLApprovalAlreadyProcessedError as e:
        raise ConflictError(str(e)) from e
    except HITLApprovalExpiredError as e:
        raise GoneError(str(e)) from e
    except HITLApprovalValidationError as e:
        raise BadRequestError(str(e)) from e
    except HITLPermissionDeniedError as e:
        raise ForbiddenError(str(e)) from e
    except HITLServiceError as e:
        logger.error(f"Error approving gate {approval_id}: {str(e)}")
        raise KasalError(str(e)) from e


@router.post("/approvals/{approval_id}/reject", response_model=HITLActionResponse)
async def reject_gate(
    approval_id: int,
    request: HITLRejectRequest,
    service: HITLServiceDep,
    relauncher: HITLRelauncherDep,
    group_context: GroupContextDep,
) -> HITLActionResponse:
    """
    Reject an HITL gate.

    Options:
    - action=reject: Fail the flow execution
    - action=retry: Re-run the previous crew and return to the gate
    """
    try:
        result = await service.reject(
            approval_id=approval_id,
            rejected_by=group_context.group_email or "unknown",
            group_id=require_group_id(group_context),
            reason=request.reason,
            action=request.action,
            user_token=group_context.access_token,  # OBO auth for a retry
            relauncher=relauncher,
        )
        return result

    except HITLApprovalNotFoundError as e:
        raise NotFoundError(str(e)) from e
    except HITLApprovalAlreadyProcessedError as e:
        raise ConflictError(str(e)) from e
    except HITLApprovalExpiredError as e:
        raise GoneError(str(e)) from e
    except HITLPermissionDeniedError as e:
        raise ForbiddenError(str(e)) from e
    except HITLServiceError as e:
        logger.error(f"Error rejecting gate {approval_id}: {str(e)}")
        raise KasalError(str(e)) from e


@router.get("/execution/{execution_id}", response_model=ExecutionHITLStatus)
async def get_execution_hitl_status(
    execution_id: str,
    service: HITLServiceDep,
    group_context: GroupContextDep,
    include_snapshot: bool = Query(
        True,
        description="Include each approval's flow_state_snapshot. Pollers pass false.",
    ),
) -> ExecutionHITLStatus:
    """
    Get HITL status for a specific execution.

    Returns information about any pending or completed HITL gates
    for the given execution.
    """
    try:
        return await service.get_execution_hitl_status(
            execution_id=execution_id,
            group_id=require_group_id(group_context),
            include_snapshot=include_snapshot,
        )
    except HITLServiceError as e:
        logger.error(f"Error getting execution HITL status: {str(e)}")
        raise KasalError(str(e)) from e


# =============================================================================
# Webhook Endpoints
# =============================================================================


@router.get("/webhooks", response_model=HITLWebhookListResponse)
async def list_webhooks(
    service: HITLWebhookServiceDep,
    group_context: GroupContextDep,
) -> HITLWebhookListResponse:
    """
    List all HITL webhooks for the current user's group.
    """
    try:
        return await service.list_webhooks(group_id=require_group_id(group_context))
    except HITLWebhookServiceError as e:
        logger.error(f"Error listing webhooks: {str(e)}")
        raise KasalError(str(e)) from e


@router.post(
    "/webhooks", response_model=HITLWebhookResponse, status_code=status.HTTP_201_CREATED
)
async def create_webhook(
    webhook_data: HITLWebhookCreate,
    service: HITLWebhookServiceDep,
    group_context: GroupContextDep,
) -> HITLWebhookResponse:
    """
    Create a new HITL webhook.

    The webhook will be called when HITL events occur (gate_reached,
    gate_approved, gate_rejected, gate_timeout) based on the events
    list in the configuration.
    """
    try:
        return await service.create_webhook(
            webhook_data=webhook_data, group_id=require_group_id(group_context)
        )

    except HITLWebhookServiceError as e:
        logger.error(f"Error creating webhook: {str(e)}")
        raise KasalError(str(e)) from e


@router.get("/webhooks/{webhook_id}", response_model=HITLWebhookResponse)
async def get_webhook(
    webhook_id: int,
    service: HITLWebhookServiceDep,
    group_context: GroupContextDep,
) -> HITLWebhookResponse:
    """
    Get a specific HITL webhook by ID.
    """
    try:
        return await service.get_webhook(
            webhook_id=webhook_id, group_id=require_group_id(group_context)
        )
    except HITLWebhookNotFoundError as e:
        raise NotFoundError(str(e)) from e
    except HITLWebhookServiceError as e:
        logger.error(f"Error getting webhook {webhook_id}: {str(e)}")
        raise KasalError(str(e)) from e


@router.patch("/webhooks/{webhook_id}", response_model=HITLWebhookResponse)
async def update_webhook(
    webhook_id: int,
    webhook_data: HITLWebhookUpdate,
    service: HITLWebhookServiceDep,
    group_context: GroupContextDep,
) -> HITLWebhookResponse:
    """
    Update an existing HITL webhook.
    """
    try:
        return await service.update_webhook(
            webhook_id=webhook_id,
            webhook_data=webhook_data,
            group_id=require_group_id(group_context),
        )

    except HITLWebhookNotFoundError as e:
        raise NotFoundError(str(e)) from e
    except HITLWebhookServiceError as e:
        logger.error(f"Error updating webhook {webhook_id}: {str(e)}")
        raise KasalError(str(e)) from e


@router.delete("/webhooks/{webhook_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_webhook(
    webhook_id: int,
    service: HITLWebhookServiceDep,
    group_context: GroupContextDep,
) -> None:
    """
    Delete an HITL webhook.
    """
    try:
        await service.delete_webhook(
            webhook_id=webhook_id, group_id=require_group_id(group_context)
        )

    except HITLWebhookNotFoundError as e:
        raise NotFoundError(str(e)) from e
    except HITLWebhookServiceError as e:
        logger.error(f"Error deleting webhook {webhook_id}: {str(e)}")
        raise KasalError(str(e)) from e
