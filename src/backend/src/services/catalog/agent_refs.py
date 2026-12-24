"""Check that the agents a task or crew names exist in the workspace.

Split out of ``references.py`` so ``tasks.py`` can use the agent check without
importing ``references.py``, which imports the task service for its own check.
Keeping the agent check here is what stops ``references`` <-> ``tasks`` from
being a cycle.

Lookups go through ``AgentService.get_with_group_check``, so an id from another
workspace reads as missing rather than leaking that it exists.
"""

from typing import Iterable, List, Optional

from sqlalchemy.ext.asyncio import AsyncSession

from src.core.exceptions import UnprocessableEntityError
from src.utils.user_context import GroupContext


async def require_agents(
    session: AsyncSession,
    agent_ids: Iterable[Optional[str]],
    group_context: Optional[GroupContext],
) -> None:
    """Raise 422 unless every non-empty id is an agent in the workspace."""
    from src.services.catalog.agents import AgentService

    service = AgentService(session)
    missing = [
        agent_id
        for agent_id in distinct_ids(agent_ids)
        if await service.get_with_group_check(agent_id, group_context) is None
    ]
    if missing:
        raise UnprocessableEntityError(detail=f"Unknown agent id(s): {missing}")


def distinct_ids(ids: Iterable[Optional[str]]) -> List[str]:
    """The non-empty ids, as strings, in first-seen order without repeats."""
    seen: List[str] = []
    for value in ids:
        text = str(value) if value is not None else ""
        if text and text not in seen:
            seen.append(text)
    return seen
