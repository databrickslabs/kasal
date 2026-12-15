"""The requesting user's Databricks token, for a tool that acts as the user.

``ToolFactory`` carried this lookup inline in several construction branches;
it lives here so new tools reuse it instead of growing the factory, which is
over the file-size ceiling.

Sources, first found wins: the tool's own config, the token the factory was
built with, then the request's ``UserContext`` (its token, else the group
context's). None means the caller falls back to the teamspace's PAT.
"""

import logging
from typing import Mapping, Optional

logger = logging.getLogger(__name__)


def resolve_user_token(
    tool_config: Mapping[str, object],
    factory_token: Optional[str],
    tool_label: str,
) -> Optional[str]:
    """The user token ``tool_label`` should act with, or None."""
    configured = tool_config.get("user_token")
    if isinstance(configured, str) and configured:
        return configured
    if factory_token:
        return factory_token
    from src.utils.user_context import UserContext

    token = UserContext.get_user_token()
    if token:
        logger.info("Extracted user token for %s OBO", tool_label)
        return str(token)
    group_context = UserContext.get_group_context()
    if group_context and group_context.access_token:
        logger.info("Found the user token for %s in the group context", tool_label)
        return str(group_context.access_token)
    logger.warning(
        "No user token for %s; it falls back to the teamspace PAT", tool_label
    )
    return None
