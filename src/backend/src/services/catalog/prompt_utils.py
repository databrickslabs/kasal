"""Prompt-template lookup for legacy callers.

This reads a DB-backed template, so it lives with the services that own the
data rather than in ``utils``. New parsing callers use core.llm.robust_json;
template lookups use TemplateService.get_template_content directly.
"""

from typing import Optional

from sqlalchemy.orm import Session

from src.services.catalog.templates import TemplateService

__all__ = ["get_prompt_template"]


async def get_prompt_template(
    db: Session, name: str, default_template: Optional[str] = None
) -> Optional[str]:
    """
    Legacy wrapper for TemplateService.get_template_content.

    This function is kept for backward compatibility with existing code.
    New code should use TemplateService.get_template_content directly.

    Args:
        db: Database session
        name: The name of the prompt template to retrieve
        default_template: A default template to use if the database lookup fails

    Returns:
        The template as a string, the default template if provided and the template wasn't found,
        or None if no template was found and no default was provided
    """
    # get_template_content is an instance method: calling it on the class passed
    # ``name`` as ``self``. Bind a service to the caller's session.
    return await TemplateService(db).get_template_content(name, default_template)
