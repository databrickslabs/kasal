"""Check that the agents and tasks a catalog row names exist in the workspace.

A task's ``agent_id`` and a crew's ``agent_ids`` / ``task_ids`` are plain
strings with no foreign key a client cannot get past: ``POST /tasks`` with an
unknown ``agent_id`` reached the database and came back as a 500, and a crew
naming agents and tasks that do not exist was saved and only failed when run.
Both are the caller's mistake, so both are a 422 naming the missing ids.

Lookups go through the owning services' ``get_with_group_check``, so an id
from another workspace reads as missing rather than leaking that it exists.
"""

from typing import Iterable, Optional

from sqlalchemy.ext.asyncio import AsyncSession

from src.core.exceptions import UnprocessableEntityError
from src.services.catalog.agent_refs import distinct_ids, require_agents
from src.services.catalog.tasks import TaskService
from src.utils.user_context import GroupContext

__all__ = ["require_agents", "require_tasks"]


async def require_tasks(
    session: AsyncSession,
    task_ids: Iterable[Optional[str]],
    group_context: Optional[GroupContext],
) -> None:
    """Raise 422 unless every non-empty id is a task in the workspace."""
    service = TaskService(session)
    missing = [
        task_id
        for task_id in distinct_ids(task_ids)
        if await service.get_with_group_check(task_id, group_context) is None
    ]
    if missing:
        raise UnprocessableEntityError(detail=f"Unknown task id(s): {missing}")
