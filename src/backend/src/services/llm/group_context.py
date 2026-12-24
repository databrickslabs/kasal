"""The tenant group id of the ambient request, for LLM and embedding calls.

A leaf module: it imports only the user context, so both ``LLMManager`` and
``embeddings`` can use it without importing each other.
"""

import logging
from typing import Optional

logger = logging.getLogger(__name__)


def get_group_id_from_context(required: bool = True) -> Optional[str]:
    """Get group_id from UserContext for multi-tenant isolation.

    Args:
        required: If True, raises ValueError when group_id is not available.
                 If False, returns None when group_id is not available.

    Returns:
        group_id string if available, None if not available and not required

    Raises:
        ValueError: If group_id is not available and required=True
    """
    from src.utils.user_context import UserContext

    try:
        group_context = UserContext.get_group_context()
        if group_context and hasattr(group_context, "primary_group_id"):
            group_id = group_context.primary_group_id
            if group_id:
                return group_id
    except Exception as e:  # noqa: BLE001 - logged; the caller decides via `required`
        logger.warning("Could not get group_id from UserContext: %s", e)

    # If group_id is required, raise error
    if required:
        logger.error(
            "Cannot retrieve API keys: no group_id available (multi-tenant isolation required)"
        )
        raise ValueError(
            "group_id is required for API key operations (multi-tenant isolation)"
        )

    # Otherwise return None
    return None
