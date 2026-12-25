"""
API router for template generation operations.

This module provides API endpoints for generating agent templates
with proper validation and error handling.
"""

import json
import logging
from typing import Annotated

from fastapi import APIRouter, Depends

from src.core.exceptions import KasalError
from src.dependencies.providers import GroupContextDep, SessionDep
from src.schemas.template_generation import (
    TemplateGenerationRequest,
    TemplateGenerationResponse,
)
from src.services.generation.templates import TemplateGenerationService

# Configure logging
logger = logging.getLogger(__name__)


# Dependency to get TemplateGenerationService
def get_template_generation_service(
    session: SessionDep, group_context: GroupContextDep
) -> TemplateGenerationService:
    """
    Dependency provider for TemplateGenerationService.

    Creates service with session following the pattern:
    Router → Service → Repository → DB

    Args:
        session: Database session from FastAPI DI (from core.dependencies)
        group_context: Group context for multi-tenant isolation (REQUIRED for security)

    Returns:
        TemplateGenerationService instance with session and group_id

    Raises:
        ValueError: If group_context is None or has no primary_group_id
    """
    # SECURITY: group_id is REQUIRED for TemplateGenerationService
    if not group_context or not group_context.primary_group_id:
        raise ValueError(
            "SECURITY: group_id is REQUIRED for TemplateGenerationService. "
            "All API key operations must be scoped to a group for multi-tenant isolation."
        )
    return TemplateGenerationService(session, group_id=group_context.primary_group_id)


# Type alias for cleaner function signatures
TemplateGenerationServiceDep = Annotated[
    TemplateGenerationService, Depends(get_template_generation_service)
]

# Create router
router = APIRouter(
    prefix="/template-generation",
    tags=["template generation"],
    responses={404: {"description": "Not found"}},
)


@router.post("/generate-templates", response_model=TemplateGenerationResponse)
async def generate_templates(
    request: TemplateGenerationRequest,
    service: TemplateGenerationServiceDep,
    group_context: GroupContextDep,
) -> TemplateGenerationResponse:
    """
    Generate templates for an agent based on role, goal, and backstory.

    This endpoint creates system, prompt, and response templates
    tailored to the agent's specifications using an LLM.
    """
    try:
        # Generate templates
        logger.info(f"Generating templates for agent role: {request.role}")
        templates_response = await service.generate_templates(request)

        logger.info(f"Successfully generated templates for agent role: {request.role}")
        return templates_response

    except json.JSONDecodeError as e:
        # Handle JSON parsing errors
        error_msg = "Failed to parse AI response as JSON"
        logger.error(error_msg)
        raise KasalError(error_msg) from e
