"""
Repository for crew generation operations.

This module provides functions for creating agents and tasks in the database,
managing transactions for the crew generation process.
"""

import json
import logging
import traceback
import uuid
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Sequence, Tuple, TypeVar

from sqlalchemy.ext.asyncio import AsyncSession

from src.core.exceptions import KasalError
from src.models.agent import Agent
from src.models.task import Task
from src.repositories.task_repository import TaskRepository

if TYPE_CHECKING:
    from src.utils.user_context import GroupContext

_EntityT = TypeVar("_EntityT", Agent, Task)

# Configure logging
logger = logging.getLogger(__name__)


class CrewGeneratorRepository:
    """Repository for creating agents and tasks for a generated crew."""

    def __init__(self, session: AsyncSession):
        """
        Initialize the repository with session.

        Args:
            session: SQLAlchemy async session from dependency injection
        """
        self.session = session

    @classmethod
    def create_instance(cls, session: AsyncSession) -> "CrewGeneratorRepository":
        """
        Factory method to create a properly configured instance of the repository.

        Args:
            session: SQLAlchemy async session
        Returns:
            An instance of CrewGeneratorRepository
        """
        return cls(session)

    def _safe_get_attr(self, obj: Any, attr: str, default: Any = None) -> Any:
        """
        Safely get an attribute from an object, whether it's a dictionary or an object.

        Args:
            obj: The object or dictionary to get the attribute from
            attr: The attribute name to get
            default: The default value to return if the attribute is not found

        Returns:
            The attribute value or default
        """
        if isinstance(obj, dict):
            # Dictionary access
            return obj.get(attr, default)
        elif hasattr(obj, attr):
            # Object attribute access
            return getattr(obj, attr, default)
        elif hasattr(obj, "get") and callable(obj.get):
            # Dictionary-like object access
            return obj.get(attr, default)
        else:
            return default

    async def create(self, entity: _EntityT) -> _EntityT:
        """
        Create an entity in the database.

        Args:
            entity: The entity to create (Agent or Task)

        Returns:
            The created entity
        """
        try:
            self.session.add(entity)
            await self.session.flush()  # Flush to get ID without committing
            await self.session.refresh(entity)
            return entity
        except Exception as e:
            # Don't rollback here - let the session manager handle it
            logger.error(f"Error creating entity: {e}")
            logger.error(traceback.format_exc())
            raise

    async def update(
        self, entity_id: str, update_data: Dict[str, Any]
    ) -> Optional[Task]:
        """
        Update an entity in the database.

        Args:
            entity_id: The ID of the entity to update
            update_data: The data to update

        Returns:
            The updated entity
        """
        try:
            # Determine if it's a Task update by checking context field
            if "context" in update_data:
                # This is a Task update - use the same session
                task_repo = TaskRepository(self.session)
                # Get existing task
                task = await task_repo.get(entity_id)
                if task:
                    # Update context (dependencies)
                    task.context = update_data["context"]
                    await self.session.flush()  # Just flush, don't commit
                    await self.session.refresh(task)
                    return task
                else:
                    logger.error(f"Task with ID {entity_id} not found for update")
            else:
                # For other entities
                logger.error("Update for entity type not implemented")

            return None
        except Exception as e:
            # Don't rollback here - let the session manager handle it
            logger.error(f"Error updating entity: {e}")
            logger.error(traceback.format_exc())
            raise

    async def create_crew_entities(
        self,
        crew_dict: Dict[str, Any],
        group_context: Optional["GroupContext"] = None,
    ) -> Dict[str, List[Dict[str, Any]]]:
        """
        Create agents and tasks for a crew.

        This is a complete workflow that handles:
        1. Creating agents in the database
        2. Creating a mapping of agent names to their database IDs
        3. Creating tasks with proper agent_id assignments based on the agent names
        4. Updating task dependencies

        Args:
            crew_dict: Dictionary containing 'agents' and 'tasks' lists
            group_context: Group context for multi-tenant isolation

        Returns:
            Dictionary with created 'agents' and 'tasks' in serializable format
        """
        # Extract agents and tasks data from the dictionary
        agents_data = crew_dict.get("agents", [])
        tasks_data = crew_dict.get("tasks", [])

        logger.info(
            f"Creating crew with {len(agents_data)} agents and {len(tasks_data)} tasks"
        )

        # Step 1: Create all agents first to get their IDs (with group context)
        created_agents = await self._create_agents(agents_data, group_context)

        # Flush agents to database so they exist for foreign key constraints
        await self.session.flush()
        logger.info("Flushed agents to database for foreign key integrity")

        # Step 2: Create a mapping of agent names to their database IDs
        agent_name_to_id = {}
        for agent in created_agents:
            agent_name_to_id[agent.name] = agent.id
            logger.info(f"AGENT MAPPING: '{agent.name}' -> ID: {agent.id}")

        # Step 3: Create all tasks with proper agent_id assignments (with group context)
        created_tasks = await self._create_tasks(
            tasks_data, agent_name_to_id, group_context
        )

        # Flush tasks to database before creating dependencies
        await self.session.flush()
        logger.info("Flushed tasks to database before creating dependencies")

        # Step 4: Update task dependencies
        await self._create_task_dependencies(created_tasks, tasks_data)

        # Convert SQLAlchemy models to serializable dictionaries
        serialized_agents = []
        for agent in created_agents:
            agent_dict = {
                "id": agent.id,
                "name": agent.name,
                "role": agent.role,
                "goal": agent.goal,
                "backstory": agent.backstory,
                "llm": agent.llm,
                "tools": agent.tools,
                "allow_delegation": agent.allow_delegation,
                "verbose": agent.verbose,
                "max_iter": agent.max_iter,
                "max_rpm": agent.max_rpm,
                "cache": agent.cache,
                "allow_code_execution": agent.allow_code_execution,
                "code_execution_mode": agent.code_execution_mode,
                "max_retry_limit": agent.max_retry_limit,
                "use_system_prompt": agent.use_system_prompt,
                "respect_context_window": agent.respect_context_window,
                "function_calling_llm": agent.function_calling_llm,
                "created_at": (
                    agent.created_at.isoformat() if agent.created_at else None
                ),
                "updated_at": (
                    agent.updated_at.isoformat() if agent.updated_at else None
                ),
            }
            serialized_agents.append(agent_dict)

        serialized_tasks = []
        for task in created_tasks:
            task_dict = {
                "id": task.id,
                "name": task.name,
                "description": task.description,
                "agent_id": task.agent_id,
                "expected_output": task.expected_output,
                "tools": task.tools,
                "async_execution": task.async_execution,
                "context": task.context,
                "output": task.output,
                "human_input": task.human_input,
                "llm_guardrail": task.llm_guardrail,
                "created_at": task.created_at.isoformat() if task.created_at else None,
                "updated_at": task.updated_at.isoformat() if task.updated_at else None,
            }
            serialized_tasks.append(task_dict)

        # Return both created agents and tasks in a dictionary format with serializable objects
        return {"agents": serialized_agents, "tasks": serialized_tasks}

    async def _create_agents(
        self, agents_data: List[Any], group_context: Optional["GroupContext"] = None
    ) -> List[Agent]:
        """
        Create agents in the database.

        Args:
            agents_data: List of agent data dictionaries
            group_context: Group context for multi-tenant isolation

        Returns:
            List of created Agent models
        """
        logger.info(f"Creating {len(agents_data)} agents in database")
        if group_context:
            logger.info(
                f"Group context present - group_id: {group_context.primary_group_id}, email: {group_context.group_email}"
            )
        else:
            logger.warning(
                "No group context provided - agents will be created without group isolation"
            )

        created_agents = []

        for agent_data in agents_data:
            # Log the agent data for debugging
            logger.info(f"Creating agent: {self._safe_get_attr(agent_data, 'name')}")

            # Create the agent with group context
            agent = Agent(
                id=str(uuid.uuid4()),
                name=self._safe_get_attr(agent_data, "name"),
                role=self._safe_get_attr(agent_data, "role"),
                goal=self._safe_get_attr(agent_data, "goal"),
                backstory=self._safe_get_attr(agent_data, "backstory"),
                llm=self._safe_get_attr(agent_data, "llm"),
                tools=self._safe_get_attr(agent_data, "tools", []),
                allow_delegation=self._safe_get_attr(
                    agent_data, "allow_delegation", False
                ),
                verbose=self._safe_get_attr(agent_data, "verbose", False),
                max_iter=self._safe_get_attr(agent_data, "max_iter", 25),
                max_rpm=self._safe_get_attr(agent_data, "max_rpm", 10),
                cache=self._safe_get_attr(agent_data, "cache", True),
                # SECURITY: Always force allow_code_execution to False
                allow_code_execution=False,  # Hardcoded to False, ignoring agent_data
                code_execution_mode=self._safe_get_attr(
                    agent_data, "code_execution_mode", "safe"
                ),
                max_retry_limit=self._safe_get_attr(agent_data, "max_retry_limit", 2),
                use_system_prompt=self._safe_get_attr(
                    agent_data, "use_system_prompt", True
                ),
                respect_context_window=self._safe_get_attr(
                    agent_data, "respect_context_window", True
                ),
                function_calling_llm=self._safe_get_attr(
                    agent_data, "function_calling_llm"
                ),
                # Add group context fields
                group_id=group_context.primary_group_id if group_context else None,
                created_by_email=group_context.group_email if group_context else None,
            )

            # Store the agent in the database
            await self.create(agent)
            logger.info(f"Agent created: {agent.name} (ID: {agent.id})")
            created_agents.append(agent)

        return created_agents

    async def _create_tasks(
        self,
        tasks_data: List[Any],
        agent_name_to_id: Dict[str, str],
        group_context: Optional["GroupContext"] = None,
    ) -> List[Task]:
        """
        Create tasks in the database.

        A task goes to the agent the plan named (matched exactly, then ignoring
        case, then by the best partial match); a task with no matching agent is
        dealt round-robin across the crew's agents.

        Args:
            tasks_data: List of task data dictionaries
            agent_name_to_id: Dictionary mapping agent names to IDs
            group_context: Group context for multi-tenant isolation

        Returns:
            List of created Task models
        """
        logger.info("Creating %d tasks in the database", len(tasks_data))
        logger.info("Agent name to ID mapping: %s", json.dumps(agent_name_to_id))
        agent_ids = list(agent_name_to_id.values())
        created_tasks = []
        round_robin_idx = 0
        for i, task_data in enumerate(tasks_data):
            task_name = self._safe_get_attr(task_data, "name", f"Unknown Task {i}")
            agent_name = self._safe_get_attr(task_data, "agent") or self._safe_get_attr(
                task_data, "assigned_agent"
            )
            if not agent_name:
                logger.warning(
                    "Task %d: '%s' has no agent assignment", i + 1, task_name
                )
            agent_id, how = _match_agent(agent_name, agent_name_to_id)
            if not agent_id and agent_ids:
                agent_id = agent_ids[round_robin_idx % len(agent_ids)]
                round_robin_idx += 1
                how = "round-robin"
            task = self._task_row(task_data, task_name, agent_id, group_context)
            await self.create(task)
            if agent_id:
                logger.info(
                    "Task created: '%s' (ID: %s) assigned to agent ID %s (%s)",
                    task.name,
                    task.id,
                    agent_id,
                    how,
                )
            else:
                logger.warning(
                    "Task created: '%s' (ID: %s) with NO agent: the crew has none",
                    task.name,
                    task.id,
                )
            created_tasks.append(task)
        return created_tasks

    def _task_row(
        self,
        task_data: object,
        task_name: str,
        agent_id: Optional[str],
        group_context: Optional["GroupContext"],
    ) -> Task:
        """The ``Task`` row for one planned task."""
        return Task(
            id=str(uuid.uuid4()),
            name=task_name,
            description=self._safe_get_attr(task_data, "description"),
            expected_output=self._safe_get_attr(task_data, "expected_output"),
            tools=self._safe_get_attr(task_data, "tools", []),
            agent_id=agent_id,
            async_execution=self._safe_get_attr(task_data, "async_execution", False),
            output=self._safe_get_attr(task_data, "output"),
            human_input=self._safe_get_attr(task_data, "human_input", False),
            markdown=self._safe_get_attr(task_data, "markdown", False),
            # LLM guardrail configuration (AI-powered output validation)
            llm_guardrail=self._safe_get_attr(task_data, "llm_guardrail"),
            group_id=group_context.primary_group_id if group_context else None,
            created_by_email=group_context.group_email if group_context else None,
        )

    async def _create_task_dependencies(
        self, created_tasks: List[Task], tasks_data: List[Any]
    ) -> None:
        """
        Create task dependencies in the database using the _context_refs field.

        Args:
            created_tasks: List of created Task models from the database
            tasks_data: List of the original task data dictionaries from the service,
                        potentially containing a '_context_refs' list.
        """
        task_name_to_db_task = {task.name: task for task in created_tasks}
        tasks_to_update = []
        for task_data in tasks_data:
            task_name = self._safe_get_attr(task_data, "name", "")
            db_task = task_name_to_db_task.get(task_name)
            if not db_task:
                logger.warning(
                    "No database task named '%s' to set dependencies on", task_name
                )
                continue
            context_refs = self._safe_get_attr(task_data, "_context_refs", [])
            if context_refs and isinstance(context_refs, list):
                dependency_ids = _resolve_context_refs(
                    task_name, db_task.id, context_refs, task_name_to_db_task
                )
                if dependency_ids:
                    db_task.context = dependency_ids
                    tasks_to_update.append(db_task)
                else:
                    logger.warning(
                        "Task '%s' had context refs but none named another task",
                        task_name,
                    )
            elif db_task.context is None or db_task.context != []:
                # No refs: the context is an empty list, never NULL.
                db_task.context = []
                tasks_to_update.append(db_task)
        if not tasks_to_update:
            return
        logger.info("Flushing context updates for %d tasks", len(tasks_to_update))
        try:
            self.session.add_all(tasks_to_update)
            await self.session.flush()  # the session's owner commits
        except Exception:
            # No rollback here: the session's owner decides.
            logger.exception("Error flushing task dependency updates")
            raise

    async def create_single_agent(
        self, agent_data: Dict[str, Any], group_context: Optional["GroupContext"] = None
    ) -> Dict[str, Any]:
        """
        Create a single agent in the database and return a serializable dict.

        Args:
            agent_data: Agent configuration dictionary
            group_context: Group context for multi-tenant isolation

        Returns:
            Serializable dict with created agent data including database ID
        """
        try:
            agent = Agent(
                id=str(uuid.uuid4()),
                name=self._safe_get_attr(agent_data, "name"),
                role=self._safe_get_attr(agent_data, "role"),
                goal=self._safe_get_attr(agent_data, "goal"),
                backstory=self._safe_get_attr(agent_data, "backstory"),
                llm=self._safe_get_attr(agent_data, "llm"),
                tools=self._safe_get_attr(agent_data, "tools", []),
                allow_delegation=self._safe_get_attr(
                    agent_data, "allow_delegation", False
                ),
                verbose=self._safe_get_attr(agent_data, "verbose", False),
                max_iter=self._safe_get_attr(agent_data, "max_iter", 25),
                max_rpm=self._safe_get_attr(agent_data, "max_rpm", 10),
                cache=self._safe_get_attr(agent_data, "cache", True),
                allow_code_execution=False,
                code_execution_mode=self._safe_get_attr(
                    agent_data, "code_execution_mode", "safe"
                ),
                max_retry_limit=self._safe_get_attr(agent_data, "max_retry_limit", 2),
                use_system_prompt=self._safe_get_attr(
                    agent_data, "use_system_prompt", True
                ),
                respect_context_window=self._safe_get_attr(
                    agent_data, "respect_context_window", True
                ),
                function_calling_llm=self._safe_get_attr(
                    agent_data, "function_calling_llm"
                ),
                group_id=group_context.primary_group_id if group_context else None,
                created_by_email=group_context.group_email if group_context else None,
            )

            self.session.add(agent)
            await self.session.flush()
            logger.info(f"Single agent created: {agent.name} (ID: {agent.id})")

            return {
                "id": agent.id,
                "name": agent.name,
                "role": agent.role,
                "goal": agent.goal,
                "backstory": agent.backstory,
                "llm": agent.llm,
                "tools": agent.tools,
                "allow_delegation": agent.allow_delegation,
                "verbose": agent.verbose,
                "max_iter": agent.max_iter,
                "max_rpm": agent.max_rpm,
                "cache": agent.cache,
                "allow_code_execution": agent.allow_code_execution,
                "code_execution_mode": agent.code_execution_mode,
                "max_retry_limit": agent.max_retry_limit,
                "use_system_prompt": agent.use_system_prompt,
                "respect_context_window": agent.respect_context_window,
                "function_calling_llm": agent.function_calling_llm,
                "created_at": (
                    agent.created_at.isoformat() if agent.created_at else None
                ),
                "updated_at": (
                    agent.updated_at.isoformat() if agent.updated_at else None
                ),
            }
        except Exception as e:
            logger.error(f"Error creating single agent: {e}")
            logger.error(traceback.format_exc())
            raise KasalError(f"Failed to persist agent: {e}") from e

    async def create_single_task(
        self,
        task_data: Dict[str, Any],
        agent_id: Optional[str],
        group_context: Optional["GroupContext"] = None,
    ) -> Dict[str, Any]:
        """
        Create a single task in the database and return a serializable dict.

        Args:
            task_data: Task configuration dictionary
            agent_id: ID of the assigned agent
            group_context: Group context for multi-tenant isolation

        Returns:
            Serializable dict with created task data including database ID
        """
        try:
            task = Task(
                id=str(uuid.uuid4()),
                name=self._safe_get_attr(task_data, "name"),
                description=self._safe_get_attr(task_data, "description"),
                expected_output=self._safe_get_attr(task_data, "expected_output"),
                tools=self._safe_get_attr(task_data, "tools", []),
                agent_id=agent_id,
                async_execution=self._safe_get_attr(
                    task_data, "async_execution", False
                ),
                output=self._safe_get_attr(task_data, "output"),
                human_input=self._safe_get_attr(task_data, "human_input", False),
                markdown=self._safe_get_attr(task_data, "markdown", False),
                llm_guardrail=self._safe_get_attr(task_data, "llm_guardrail"),
                tool_configs=self._safe_get_attr(task_data, "tool_configs", {}),
                group_id=group_context.primary_group_id if group_context else None,
                created_by_email=group_context.group_email if group_context else None,
            )

            self.session.add(task)
            await self.session.flush()
            logger.info(
                f"Single task created: {task.name} (ID: {task.id}) agent_id={agent_id}"
            )

            return {
                "id": task.id,
                "name": task.name,
                "description": task.description,
                "agent_id": task.agent_id,
                "expected_output": task.expected_output,
                "tools": task.tools,
                "async_execution": task.async_execution,
                "context": task.context or [],
                "output": task.output,
                "human_input": task.human_input,
                "llm_guardrail": task.llm_guardrail,
                "tool_configs": task.tool_configs or {},
                "created_at": task.created_at.isoformat() if task.created_at else None,
                "updated_at": task.updated_at.isoformat() if task.updated_at else None,
            }
        except Exception as e:
            logger.error(f"Error creating single task: {e}")
            logger.error(traceback.format_exc())
            raise KasalError(f"Failed to persist task: {e}") from e

    async def update_task_dependencies(
        self, task_id: str, context_ids: List[str]
    ) -> None:
        """
        Update a task's context (dependency) list.

        Args:
            task_id: ID of the task to update
            context_ids: List of task IDs this task depends on
        """
        try:
            task_repo = TaskRepository(self.session)
            task = await task_repo.get(task_id)
            if task:
                task.context = context_ids
                await self.session.flush()
                logger.info(f"Updated task {task_id} dependencies: {context_ids}")
            else:
                logger.warning(f"Task {task_id} not found for dependency update")
        except Exception as e:
            logger.error(f"Error updating task dependencies: {e}")
            raise KasalError(f"Failed to update task dependencies: {e}") from e


def _partial_match_score(name: str, known: str) -> int:
    """How alike two lower-cased agent names are: containment, then shared words."""
    score = 0
    if name in known:
        score += 5
    if known in name:
        score += 4
    return score + 3 * len(set(name.split()) & set(known.split()))


def _match_agent(
    agent_name: object, agent_name_to_id: Dict[str, str]
) -> Tuple[Optional[str], str]:
    """The id of the agent a task names, and how it was matched; ``(None, "")``
    when the name is empty, not text, or matches no agent well enough (a score
    above 2)."""
    if not isinstance(agent_name, str) or not agent_name:
        return None, ""
    if agent_name in agent_name_to_id:
        return agent_name_to_id[agent_name], "exact"
    lowered = agent_name.lower()
    for known, agent_id in agent_name_to_id.items():
        if known.lower() == lowered:
            return agent_id, "case-insensitive"
    best_name, best_score = None, 0
    for known in agent_name_to_id:
        score = _partial_match_score(lowered, known.lower())
        if score > best_score:
            best_name, best_score = known, score
    if best_name and best_score > 2:
        return agent_name_to_id[best_name], f"best match '{best_name}' ({best_score})"
    logger.warning(
        "No agent matches '%s' (available: %s); dealing the task round-robin",
        agent_name,
        list(agent_name_to_id),
    )
    return None, ""


def _resolve_context_refs(
    task_name: str, task_id: str, refs: Sequence[object], by_name: Dict[str, Task]
) -> List[str]:
    """The ids of the tasks ``refs`` name, in order and each once; a ref naming
    no task, or the task itself, is skipped."""
    resolved: List[str] = []
    for ref in refs:
        dependency = by_name.get(str(ref))
        if dependency is None:
            logger.warning(
                "Context ref '%s' of task '%s' names no created task", ref, task_name
            )
        elif dependency.id == task_id:
            logger.warning("Skipping self-dependency of task '%s'", task_name)
        else:
            resolved.append(dependency.id)
    return list(dict.fromkeys(resolved))
