import json
import logging
from typing import Annotated, Any, Dict, List
from uuid import UUID

from fastapi import APIRouter, BackgroundTasks, Depends, Path, Query, status
from pydantic import ValidationError

from src.core.exceptions import ForbiddenError, NotFoundError, UnprocessableEntityError
from src.dependencies.providers import (
    GroupContextDep,
    SessionDep,
    ToolSecretsVisibleDep,
)
from src.models.crew import Crew
from src.schemas.crew import (
    CrewCloneRequest,
    CrewCreate,
    CrewResponse,
    CrewRunRequest,
    CrewUpdate,
)
from src.schemas.crew_feedback import (
    CrewFeedbackCreateRequest,
    CrewFeedbackResponse,
    CrewFeedbackSummaryEntry,
)
from src.schemas.crew_publication import (
    CrewPublicationCreate,
    CrewPublicationResponse,
    CrewPublicationUpdate,
)
from src.schemas.execution import ExecutionCreateResponse
from src.services.catalog.crew_feedback import CrewFeedbackService
from src.services.catalog.crews import CrewService
from src.services.execution.saved_crew_run import SavedCrewRunService
from src.services.publications.publication import PublicationService
from src.utils.permissions import check_role_in_context
from src.utils.sensitive_data_utils import mask_sensitive_strings

router = APIRouter(
    prefix="/crews",
    tags=["crews"],
    responses={404: {"description": "Not found"}},
)

# Set up logging
logger = logging.getLogger(__name__)


# Dependency to get CrewService
def get_crew_service(session: SessionDep) -> CrewService:
    return CrewService(session)


def get_saved_crew_run_service(session: SessionDep) -> SavedCrewRunService:
    return SavedCrewRunService(session)


SavedCrewRunServiceDep = Annotated[
    SavedCrewRunService, Depends(get_saved_crew_run_service)
]


def _crew_to_response(crew: Crew, secrets_visible: bool = True) -> CrewResponse:
    """Serialize a Crew model to CrewResponse including ALL execution-config fields.

    Building CrewResponse field-by-field previously listed only id/name/ids/nodes/
    edges/timestamps, silently dropping process/reasoning/llms (and now
    reasoning_config) on every GET/POST/PUT — so a crew saved to the catalog
    reloaded with empty/default execution config. Centralized here so the response
    can never diverge from the model again.

    ``secrets_visible=False`` masks the credentials in ``nodes`` and
    ``tool_configs`` (a copy; the row is untouched).
    """
    nodes = crew.nodes or []
    tool_configs = getattr(crew, "tool_configs", None)
    if not secrets_visible:
        nodes = mask_sensitive_strings(nodes)
        tool_configs = mask_sensitive_strings(tool_configs)
    return CrewResponse(
        id=crew.id,
        name=crew.name,
        agent_ids=crew.agent_ids,
        task_ids=crew.task_ids,
        nodes=nodes,
        edges=crew.edges or [],
        created_at=crew.created_at.isoformat(),
        updated_at=crew.updated_at.isoformat(),
        # getattr defaults: real Crew models always have these columns; defensive
        # against partial stubs (and forward-compatible if a column is missing).
        process=getattr(crew, "process", None) or "sequential",
        reasoning=getattr(crew, "reasoning", False),
        reasoning_llm=getattr(crew, "reasoning_llm", None),
        reasoning_config=getattr(crew, "reasoning_config", None),
        manager_llm=getattr(crew, "manager_llm", None),
        tool_configs=tool_configs,
        memory=getattr(crew, "memory", True),
        verbose=getattr(crew, "verbose", True),
        max_rpm=getattr(crew, "max_rpm", None),
        group_id=getattr(crew, "group_id", None),
        created_by_email=getattr(crew, "created_by_email", None),
    )


@router.get("", response_model=List[CrewResponse])
async def list_crews(
    service: Annotated[CrewService, Depends(get_crew_service)],
    group_context: GroupContextDep,
    secrets_visible: ToolSecretsVisibleDep,
) -> List[CrewResponse]:
    """
    Retrieve all crews for the current group.

    Any member (Operator / Editor / Admin). Stored credentials in nodes and
    tool_configs are masked for members without builder rights.

    Args:
        service: Crew service injected by dependency
        group_context: Group context from headers
        secrets_visible: Whether the caller may read stored credentials

    Returns:
        List of crews for current group
    """
    crews = await service.find_by_group(group_context)
    return [_crew_to_response(crew, secrets_visible) for crew in crews]


def get_crew_feedback_service(session: SessionDep) -> CrewFeedbackService:
    return CrewFeedbackService(session)


@router.get("/feedback-summary", response_model=List[CrewFeedbackSummaryEntry])
async def crew_feedback_summary(
    group_context: GroupContextDep,
    service: Annotated[CrewFeedbackService, Depends(get_crew_feedback_service)],
) -> List[CrewFeedbackSummaryEntry]:
    """Per-crew thumbs up/down counts for this workspace's catalog view.

    NOTE: registered BEFORE /{crew_id} — a literal segment would otherwise be
    parsed (and rejected) as a UUID path param.
    """
    return [
        CrewFeedbackSummaryEntry(**row) for row in await service.summary(group_context)
    ]


@router.post(
    "/{crew_id}/feedback",
    response_model=CrewFeedbackResponse,
    status_code=status.HTTP_201_CREATED,
)
async def add_crew_feedback(
    crew_id: Annotated[UUID, Path(title="The ID of the crew")],
    request: CrewFeedbackCreateRequest,
    group_context: GroupContextDep,
    service: Annotated[CrewFeedbackService, Depends(get_crew_feedback_service)],
) -> CrewFeedbackResponse:
    """Record a thumbs up/down on a cataloged crew (down requires a comment)."""
    try:
        record = await service.add_feedback(
            crew_id=str(crew_id),
            rating=request.rating,
            comment=request.comment,
            group_context=group_context,
        )
    except ValueError as e:
        raise UnprocessableEntityError(str(e)) from e
    return CrewFeedbackResponse.model_validate(record)


@router.get("/{crew_id}/feedback", response_model=List[CrewFeedbackResponse])
async def list_crew_feedback(
    crew_id: Annotated[UUID, Path(title="The ID of the crew")],
    group_context: GroupContextDep,
    service: Annotated[CrewFeedbackService, Depends(get_crew_feedback_service)],
) -> List[CrewFeedbackResponse]:
    """All feedback entries for a crew (newest first) — incl. down-vote comments."""
    records = await service.list_for_crew(str(crew_id), group_context)
    return [CrewFeedbackResponse.model_validate(r) for r in records]


@router.get("/{crew_id}", response_model=CrewResponse)
async def get_crew(
    crew_id: Annotated[UUID, Path(title="The ID of the crew to get")],
    service: Annotated[CrewService, Depends(get_crew_service)],
    group_context: GroupContextDep,
    secrets_visible: ToolSecretsVisibleDep,
) -> CrewResponse:
    """
    Get a specific crew by ID for the current group.

    Any member (Operator / Editor / Admin). Stored credentials in nodes and
    tool_configs are masked for members without builder rights.

    Args:
        crew_id: ID of the crew to get
        service: Crew service injected by dependency
        group_context: Group context from headers
        secrets_visible: Whether the caller may read stored credentials

    Returns:
        Crew if found and belongs to group

    Raises:
        HTTPException: If crew not found or doesn't belong to group
    """
    crew = await service.get_by_group(crew_id, group_context)
    if not crew:
        raise NotFoundError("Crew not found")
    return _crew_to_response(crew, secrets_visible)


@router.post("", response_model=CrewResponse, status_code=status.HTTP_201_CREATED)
async def create_crew(
    crew_in: CrewCreate,
    service: Annotated[CrewService, Depends(get_crew_service)],
    group_context: GroupContextDep,
    overwrite: bool = Query(
        False,
        description="Replace an existing crew of the same name instead of failing with 409.",
    ),
) -> CrewResponse:
    """
    Create a new crew for the current group.
    Only Editors and Admins can create crews.

    Args:
        crew_in: Crew data for creation
        service: Crew service injected by dependency
        group_context: Group context from headers
        overwrite: When true, replace an existing same-named crew instead of 409.

    Returns:
        Created crew
    """
    # Check permissions - only editors and admins can create crews
    if not check_role_in_context(group_context, ["admin", "editor"]):
        raise ForbiddenError("Only editors and admins can create crews")

    try:
        # Use the group-aware create method
        crew = await service.create_with_group(
            crew_in, group_context, overwrite=overwrite
        )

        # Format the response
        return _crew_to_response(crew)
    except ValidationError as e:
        logger.error(f"Validation error: {e.errors()}")
        raise UnprocessableEntityError(str(e)) from e


@router.post(
    "/{crew_id}/clone",
    response_model=CrewResponse,
    status_code=status.HTTP_201_CREATED,
)
async def clone_crew(
    crew_id: UUID,
    body: CrewCloneRequest,
    service: Annotated[CrewService, Depends(get_crew_service)],
    group_context: GroupContextDep,
) -> CrewResponse:
    """Clone a crew into a new, independent crew ("Save as new crew").

    Duplicates the crew's agents and tasks (new rows) and rebuilds the canvas with
    the clone's IDs, so editing the copy never changes the original. Only editors
    and admins can create crews.

    Args:
        crew_id: ID of the crew to clone
        body: Clone options (new name; defaults to "<original> (copy)")
        service: Crew service injected by dependency
        group_context: Group context from headers

    Returns:
        The newly created crew
    """
    if not check_role_in_context(group_context, ["admin", "editor"]):
        raise ForbiddenError("Only editors and admins can create crews")

    crew = await service.clone_with_group(crew_id, body.name, group_context)
    if not crew:
        raise NotFoundError(f"Crew {crew_id} not found")
    return _crew_to_response(crew)


@router.post(
    "/{crew_id}/run",
    response_model=ExecutionCreateResponse,
    status_code=status.HTTP_200_OK,
)
async def run_crew(
    crew_id: UUID,
    background_tasks: BackgroundTasks,
    service: SavedCrewRunServiceDep,
    group_context: GroupContextDep,
    body: CrewRunRequest | None = None,
) -> ExecutionCreateResponse:
    """Run a saved crew by id, as it is saved now.

    The server builds the run configuration from the crew's rows and its saved
    settings (process, manager model, reasoning), so a caller without a canvas
    (the headless CLI, a script) needs only the id. The run is followed with
    the same endpoints as one started with ``POST /executions``
    (``GET /executions/{execution_id}/status``), and answers 200 like it.

    Admins, editors and operators can run a crew. The run uses the credentials
    saved in the crew's tool settings, which an operator cannot read; that is
    why this route checks the role although ``POST /executions``, where the
    caller sends the whole definition, does not.

    Args:
        crew_id: ID of the saved crew
        background_tasks: FastAPI background tasks
        service: Saved-crew run service injected by dependency
        group_context: Group context from headers
        body: Optional inputs and run-level model

    Returns:
        The execution id, its initial status and the run name
    """
    if not check_role_in_context(group_context, ["admin", "editor", "operator"]):
        raise ForbiddenError("Only admins, editors and operators can run a crew")

    request = body or CrewRunRequest()
    created = await service.start(
        crew_id,
        group_context,
        inputs=request.inputs,
        model=request.model,
        background_tasks=background_tasks,
        run_timeout_seconds=request.run_timeout_seconds,
    )
    return ExecutionCreateResponse.model_validate(created)


@router.post("/debug", response_model=None)
async def debug_crew_data(
    crew_in: CrewCreate,
    group_context: GroupContextDep,
) -> Dict[str, Any]:
    """
    Debug endpoint to validate crew data structure without saving.

    Args:
        crew_in: Crew data to validate
        group_context: Group context from headers

    Returns:
        Validation result
    """
    try:
        # Convert to dict and back to ensure it's valid
        data_dict = crew_in.model_dump()
        logger.info("Data validation successful")
        logger.info(f"Crew name: {data_dict['name']}")
        logger.info(f"Agent IDs: {data_dict['agent_ids']}")
        logger.info(f"Task IDs: {data_dict['task_ids']}")
        logger.info(f"Number of nodes: {len(data_dict['nodes'])}")
        logger.info(f"Number of edges: {len(data_dict['edges'])}")
        return {
            "status": "success",
            "message": "Data validation successful",
            "data": {
                "name": data_dict["name"],
                "agent_ids": data_dict["agent_ids"],
                "task_ids": data_dict["task_ids"],
                "node_count": len(data_dict["nodes"]),
                "edge_count": len(data_dict["edges"]),
            },
        }
    except ValidationError as e:
        logger.error(f"Validation error: {e.json()}")
        return {
            "status": "error",
            "message": "Validation failed",
            "errors": json.loads(e.json()),
        }
    except Exception as e:
        logger.error(f"Unexpected error: {str(e)}")
        return {"status": "error", "message": f"Unexpected error: {str(e)}"}


@router.put("/{crew_id}", response_model=CrewResponse)
async def update_crew(
    crew_id: Annotated[UUID, Path(title="The ID of the crew to update")],
    crew_update: CrewUpdate,
    service: Annotated[CrewService, Depends(get_crew_service)],
    group_context: GroupContextDep,
) -> CrewResponse:
    """
    Update a crew for the current group.
    Only Editors and Admins can update crews.

    Args:
        crew_id: ID of the crew to update
        crew_update: Crew data for update (only provided fields will be updated)
        service: Crew service injected by dependency
        group_context: Group context from headers

    Returns:
        Updated crew

    Raises:
        HTTPException: If crew not found or doesn't belong to group
    """
    # Check permissions - only editors and admins can update crews
    if not check_role_in_context(group_context, ["admin", "editor"]):
        raise ForbiddenError("Only editors and admins can update crews")

    try:
        updated_crew = await service.update_with_partial_data_by_group(
            crew_id, crew_update, group_context
        )
        if not updated_crew:
            raise NotFoundError("Crew not found")
        return _crew_to_response(updated_crew)
    except ValidationError as e:
        logger.error(f"Validation error: {e.errors()}")
        raise UnprocessableEntityError(str(e)) from e


@router.delete("/{crew_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_crew(
    crew_id: Annotated[UUID, Path(title="The ID of the crew to delete")],
    service: Annotated[CrewService, Depends(get_crew_service)],
    group_context: GroupContextDep,
) -> None:
    """
    Delete a crew for the current group.
    Only Editors and Admins can delete crews.

    Args:
        crew_id: ID of the crew to delete
        service: Crew service injected by dependency
        group_context: Group context from headers

    Raises:
        HTTPException: If crew not found or doesn't belong to group
    """
    # Check permissions - only editors and admins can delete crews
    if not check_role_in_context(group_context, ["admin", "editor"]):
        raise ForbiddenError("Only editors and admins can delete crews")

    deleted = await service.delete_by_group(crew_id, group_context)
    if not deleted:
        raise NotFoundError("Crew not found")


@router.delete("", status_code=status.HTTP_204_NO_CONTENT)
async def delete_all_crews(
    service: Annotated[CrewService, Depends(get_crew_service)],
    group_context: GroupContextDep,
) -> None:
    """
    Delete all crews for the current group.
    Only Admins can delete all crews.

    Args:
        service: Crew service injected by dependency
        group_context: Group context from headers
    """
    # Check permissions - only admins can delete all crews
    if not check_role_in_context(group_context, ["admin"]):
        raise ForbiddenError("Only admins can delete all crews")

    await service.delete_all_by_group(group_context)


# ---------------------------------------------------------------------------
# Publication — exposing a crew to callers OUTSIDE this Kasal instance.
#
# Publication lives on the crew rather than in a protocol-specific admin area,
# because it is one decision ("expose this crew, over these protocols") and not
# two features. One record drives both the MCP tool list and the A2A Agent
# Card's skills[]; see services/external/ for why that is one record.
# ---------------------------------------------------------------------------


def get_publication_service(session: SessionDep) -> PublicationService:
    return PublicationService(session)


@router.post("/{crew_id}/publish", response_model=CrewPublicationResponse)
async def publish_crew(
    crew_id: Annotated[UUID, Path(title="The ID of the crew to publish")],
    publication: CrewPublicationCreate,
    crew_service: Annotated[CrewService, Depends(get_crew_service)],
    service: Annotated[PublicationService, Depends(get_publication_service)],
    group_context: GroupContextDep,
) -> CrewPublicationResponse:
    """Expose a crew over the listed external protocols.

    Idempotent: publishing an already-published crew updates its record.

    Admins and editors only. Making a crew reachable from outside the workspace
    is a higher-consequence action than editing one, and the same people who may
    change a crew are the people who may expose it.
    """
    if not check_role_in_context(group_context, ["admin", "editor"]):
        raise ForbiddenError("Only editors and admins can publish crews")

    # Resolve the crew through the group-scoped service FIRST, so a caller
    # cannot publish another workspace's crew by id.
    crew = await crew_service.get_by_group(crew_id, group_context)
    if not crew:
        raise NotFoundError("Crew not found")

    row = await service.publish(
        str(crew_id), publication, group_context, entity_type="crew"
    )
    return CrewPublicationResponse.model_validate(row)


@router.get("/{crew_id}/publish", response_model=CrewPublicationResponse)
async def get_crew_publication(
    crew_id: Annotated[UUID, Path(title="The ID of the crew")],
    service: Annotated[PublicationService, Depends(get_publication_service)],
    group_context: GroupContextDep,
) -> CrewPublicationResponse:
    """The crew's publication record, or 404 if it is not published."""
    row = await service.repository.find_by_entity(
        entity_type="crew",
        entity_id=str(crew_id),
        group_ids=group_context.group_ids or [],
    )
    if not row:
        raise NotFoundError("Crew is not published")
    return CrewPublicationResponse.model_validate(row)


@router.patch("/{crew_id}/publish", response_model=CrewPublicationResponse)
async def update_crew_publication(
    crew_id: Annotated[UUID, Path(title="The ID of the crew")],
    publication: CrewPublicationUpdate,
    service: Annotated[PublicationService, Depends(get_publication_service)],
    group_context: GroupContextDep,
) -> CrewPublicationResponse:
    """Adjust an existing publication. Omitted fields are left alone."""
    if not check_role_in_context(group_context, ["admin", "editor"]):
        raise ForbiddenError("Only editors and admins can change a publication")

    row = await service.update(
        str(crew_id), publication, group_context, entity_type="crew"
    )
    if not row:
        raise NotFoundError("Crew is not published")
    return CrewPublicationResponse.model_validate(row)


@router.delete("/{crew_id}/publish", status_code=status.HTTP_204_NO_CONTENT)
async def unpublish_crew(
    crew_id: Annotated[UUID, Path(title="The ID of the crew to unpublish")],
    service: Annotated[PublicationService, Depends(get_publication_service)],
    group_context: GroupContextDep,
) -> None:
    """Withdraw a crew from every external surface."""
    if not check_role_in_context(group_context, ["admin", "editor"]):
        raise ForbiddenError("Only editors and admins can unpublish crews")

    if not await service.unpublish(str(crew_id), group_context, entity_type="crew"):
        raise NotFoundError("Crew is not published")
