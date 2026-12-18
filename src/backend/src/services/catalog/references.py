"""Check that the agents and tasks a catalog row names exist in the workspace.

A task's ``agent_id`` and a crew's ``agent_ids`` / ``task_ids`` are plain
strings with no foreign key a client cannot get past: ``POST /tasks`` with an
unknown ``agent_id`` reached the database and came back as a 500, and a crew
naming agents and tasks that do not exist was saved and only failed when run.
Both are the caller's mistake, so both are a 422 naming the missing ids.

Lookups go through the owning services' ``get_with_group_check``, so an id
from another workspace reads as missing rather than leaking that it exists.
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
        for agent_id in _distinct(agent_ids)
        if await service.get_with_group_check(agent_id, group_context) is None
    ]
    if missing:
        raise UnprocessableEntityError(detail=f"Unknown agent id(s): {missing}")


async def require_tasks(
    session: AsyncSession,
    task_ids: Iterable[Optional[str]],
    group_context: Optional[GroupContext],
) -> None:
    """Raise 422 unless every non-empty id is a task in the workspace."""
    from src.services.catalog.tasks import TaskService

    service = TaskService(session)
    missing = [
        task_id
        for task_id in _distinct(task_ids)
        if await service.get_with_group_check(task_id, group_context) is None
    ]
    if missing:
        raise UnprocessableEntityError(detail=f"Unknown task id(s): {missing}")


def _distinct(ids: Iterable[Optional[str]]) -> List[str]:
    seen: List[str] = []
    for value in ids:
        text = str(value) if value is not None else ""
        if text and text not in seen:
            seen.append(text)
    return seen
