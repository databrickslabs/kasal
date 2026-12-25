"""Resolving the tools a request names against the workspace catalog."""

import logging
from typing import Dict, List, Mapping, Optional

from sqlalchemy.ext.asyncio import AsyncSession

from src.core.exceptions import BadRequestError
from src.utils.user_context import GroupContext

from .intent_rules import resolve_effective_tools

logger = logging.getLogger(__name__)


async def enabled_tool_ids(
    session: AsyncSession,
    requested: List[str],
    group_context: Optional[GroupContext],
) -> Dict[str, str]:
    """Title -> id for the workspace's enabled tools, refusing ids no longer enabled.

    Builder pickers persist stable tool ids, while the generation prompts use titles.
    Ids are resolved only through this workspace's enabled catalog, so a tool that was
    switched off after it was picked raises instead of reaching a generated crew.
    """
    from src.services.tools.tool_service import ToolService

    enabled = await ToolService(session).get_enabled_tools_for_group(group_context)
    enabled_titles = {tool.title: str(tool.id) for tool in enabled.tools}
    requested_ids = {str(tool) for tool in requested if str(tool).isdecimal()}
    if not requested_ids <= set(enabled_titles.values()):
        raise BadRequestError(
            "The selected tools are no longer enabled in this teamspace"
        )
    return enabled_titles


async def resolve_request_tools(
    session: AsyncSession,
    requested: Optional[List[str]],
    group_context: Optional[GroupContext],
    enabled_titles: Mapping[str, Optional[str]],
) -> List[str]:
    """The tools generation may use: the request's picks, narrowed to what is enabled.

    A client-supplied request.tools is only a PREFERENCE. It is intersected with
    the workspace's ENABLED set so a stale or over-broad selection can't smuggle
    in a tool that isn't enabled for this workspace. ``enabled_titles`` is the set
    already fetched for this request; id-shaped picks are resolved against the
    catalog instead.
    """
    if requested and any(str(tool).isdecimal() for tool in requested):
        # Builder pickers persist stable IDs; the generation prompts use titles.
        enabled_titles = await enabled_tool_ids(session, requested, group_context)
    effective_tools = resolve_effective_tools(requested, enabled_titles)
    if requested:
        # A pick is accepted by its title or, for builder pickers, by its id.
        accepted = set(enabled_titles) | {
            str(tool_id) for tool_id in enabled_titles.values() if tool_id is not None
        }
        dropped = [t for t in requested if enabled_titles and str(t) not in accepted]
        if dropped:
            logger.info("Dropped non-enabled tools from request.tools: %s", dropped)
    return effective_tools
