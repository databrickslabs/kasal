import logging
from typing import List, Optional

from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession

from src.models.task import Task
from src.repositories.base_repository import BaseRepository

# This repository RECEIVES its session and never opens one. Naming any session
# factory or engine here is a hard failure — NEVER_ACQUIRE_PREFIXES in
# tests/unit/architecture/test_sessions_go_through_the_router.py covers
# repositories/ with no allowlist. See src/repositories/CLAUDE.md.

logger = logging.getLogger(__name__)

#: Root columns that mirror a key of the same name in ``config``.
_CONFIG_MIRRORED_FIELDS = (
    "output_pydantic",
    "output_json",
    "output_file",
    "callback",
    "guardrail",
)


def _mirror_config_into_root(obj_in: dict, config: dict, *, replace: bool) -> None:
    """Copy the mirrored keys of ``config`` onto the root columns of ``obj_in``.

    ``replace=False`` (a create) copies only the keys the config sets to a truthy
    value. ``replace=True`` (an update that SENT a config) makes every mirrored
    column follow the config, None included, because the sent config replaces
    the stored one. ``llm_guardrail`` follows whenever the config names it —
    None included, which is how it is cleared.
    """
    for field in _CONFIG_MIRRORED_FIELDS:
        if replace:
            obj_in[field] = config.get(field) or None
        elif field in config and config[field]:
            obj_in[field] = config[field]
    if "llm_guardrail" in config:
        obj_in["llm_guardrail"] = config["llm_guardrail"]


def _mirror_root_into_config(obj_in: dict) -> None:
    """Copy the root fields ``obj_in`` sets into ``obj_in["config"]``.

    A mirrored column travels when truthy, ``llm_guardrail`` whenever it is
    present (None clears it) and ``markdown`` whenever it is not None (False is
    a value).
    """
    config = obj_in["config"]
    for field in _CONFIG_MIRRORED_FIELDS:
        if field in obj_in and obj_in[field]:
            config[field] = obj_in[field]
    if "llm_guardrail" in obj_in:
        config["llm_guardrail"] = obj_in["llm_guardrail"]
    if "markdown" in obj_in and obj_in["markdown"] is not None:
        config["markdown"] = obj_in["markdown"]


def _mirror_config_markdown_into_root(obj_in: dict) -> None:
    """A config that names ``markdown`` (not None) sets the root column too."""
    config = obj_in.get("config")
    if config is not None and config.get("markdown") is not None:
        obj_in["markdown"] = config["markdown"]


class TaskRepository(BaseRepository[Task, str]):
    """
    Repository for Task model with custom query methods.
    Inherits base CRUD operations from BaseRepository.
    """

    def __init__(self, session: AsyncSession):
        """
        Initialize the repository with session.

        Args:
            session: SQLAlchemy async session
        """
        super().__init__(Task, session)

    async def get(self, id: str) -> Optional[Task]:
        """
        Get a single task by ID.

        Args:
            id: ID of the task to get

        Returns:
            The task if found, else None
        """
        try:
            query = select(self.model).where(self.model.id == id)
            result = await self.session.execute(query)
            return result.scalars().first()
        except Exception:
            await self.session.rollback()
            raise

    async def create(self, obj_in: dict) -> Task:
        """
        Create a new task.

        ``config`` and the root columns that mirror it are synchronised both
        ways before the row is built. ``agent_id`` None is kept as None: an
        empty string would violate the PostgreSQL foreign key.

        Args:
            obj_in: Dictionary of values to create model with

        Returns:
            The created task
        """
        try:
            config = obj_in.get("config")
            if config is not None:
                _mirror_config_into_root(obj_in, config, replace=False)
            obj_in.setdefault("config", {})
            _mirror_root_into_config(obj_in)
            _mirror_config_markdown_into_root(obj_in)

            db_obj = self.model(**obj_in)
            self.session.add(db_obj)
            await self.session.flush()
            return db_obj
        except Exception:
            await self.session.rollback()
            raise

    async def update(self, id: str, obj_in: dict) -> Optional[Task]:
        """
        Update an existing task, leaving what ``obj_in`` does not name alone.

        - No ``config`` in ``obj_in``: the row's config is kept, and root fields
          that are sent (output_pydantic, llm_guardrail, markdown, ...) are
          mirrored into a COPY of it.
        - A ``config`` in ``obj_in`` REPLACES the stored one. Deliberately not a
          key-by-key merge: the task form clears a field by leaving it out.
          The root columns that mirror it follow, so a cleared field is
          cleared there too.
        - ``agent_id: ""`` means "not provided" and is dropped, never written
          as NULL: an unassigned row runs on the crew's first agent wherever
          the crew is rebuilt from its rows.

        Args:
            id: ID of the task to update
            obj_in: Dictionary of values to update model with

        Returns:
            The updated task if found, else None
        """
        try:
            if obj_in.get("agent_id") == "":
                obj_in.pop("agent_id")

            sent_config = obj_in.get("config")
            config_sent = sent_config is not None
            if sent_config is not None:
                # A sent config replaces the stored one, so the root columns
                # that mirror it follow it — None included. Rebuilt crews
                # (MCP/A2A, triggers, resume) project these columns, and a
                # stale one would bring a cleared schema or guardrail back.
                _mirror_config_into_root(obj_in, sent_config, replace=True)

            db_obj = await self.get(id)
            if db_obj is None:
                return None

            # Absent = untouched. A copy, not the stored dict: a JSON column
            # mutated in place is a change SQLAlchemy never writes.
            if not config_sent:
                obj_in["config"] = dict(db_obj.config or {})
            _mirror_root_into_config(obj_in)
            # Markdown follows a SENT config to the root. A kept config is not
            # a request to rewrite the root column.
            if config_sent:
                _mirror_config_markdown_into_root(obj_in)

            if "tool_configs" in obj_in:
                logger.info(
                    "Updating task %s with tool_configs: %s",
                    id,
                    sorted(obj_in.get("tool_configs") or {}),
                )
            for key, value in obj_in.items():
                setattr(db_obj, key, value)
            await self.session.flush()
            return db_obj
        except Exception:
            await self.session.rollback()
            raise

    async def delete(self, id: str) -> bool:
        """
        Delete a task by ID.

        Args:
            id: ID of the task to delete

        Returns:
            True if task was deleted, False if not found
        """
        try:
            db_obj = await self.get(id)
            if db_obj:
                await self.session.delete(db_obj)
                await self.session.flush()
                return True
            return False
        except Exception:
            await self.session.rollback()
            raise

    async def find_by_name(self, name: str) -> Optional[Task]:
        """
        Find a task by name.

        Args:
            name: Name to search for

        Returns:
            Task if found, else None
        """
        query = select(self.model).where(self.model.name == name)
        result = await self.session.execute(query)
        return result.scalars().first()

    async def find_by_agent_id(self, agent_id: str) -> List[Task]:
        """
        Find all tasks for a specific agent.

        Args:
            agent_id: ID of the agent

        Returns:
            List of tasks assigned to the agent
        """
        query = select(self.model).where(self.model.agent_id == agent_id)
        result = await self.session.execute(query)
        return list(result.scalars().all())

    async def find_all(self) -> List[Task]:
        """
        Find all tasks.

        Returns:
            List of all tasks
        """
        query = select(self.model)
        result = await self.session.execute(query)
        return list(result.scalars().all())

    async def delete_all(self) -> None:
        """
        Delete all tasks.

        Returns:
            None
        """
        stmt = delete(self.model)
        await self.session.execute(stmt)
        await self.session.flush()

    async def find_by_group_ids(self, group_ids: List[str]) -> List[Task]:
        """Tasks visible to any of these groups.

        Group scoping is a repository concern: a caller that builds this query
        itself is one `.where()` away from leaking another tenant's rows.
        """
        if not group_ids:
            return []
        stmt = select(self.model).where(self.model.group_id.in_(group_ids))
        result = await self.session.execute(stmt)
        return list(result.scalars().all())


# SyncTaskRepository and get_sync_task_repository removed
# All database operations must be async - use TaskRepository instead
