"""
Service for crew execution operations.

This module provides business logic for executing crew operations including
running execution jobs, managing execution lifecycle, and handling results.
"""

import asyncio
import logging
from collections.abc import Awaitable, Callable, Sequence
from datetime import datetime
from enum import Enum
from typing import TYPE_CHECKING, Any, Dict, Optional, TypeVar

from sqlalchemy.ext.asyncio import AsyncSession

from src.core.logger import LoggerManager
from src.db.session import routed_scoped_session
from src.models.agent import Agent
from src.models.execution_status import ExecutionStatus
from src.models.task import Task
from src.schemas.execution import CrewConfig
from src.services.catalog.agents import AgentService
from src.services.catalog.run_lookup import (
    agent_for_run,
    require_run_workspace,
    task_for_run,
)
from src.services.catalog.tasks import TaskService
from src.services.execution.crew_payload import (
    apply_llm_overrides,
    copy_run_fields,
    crew_section,
    fill_tool_configs,
    with_yaml_ids,
)

# Sync flow repository removed - use async FlowRepository instead
from src.services.execution.engine_factory import EngineFactory
from src.services.execution.kasal_flow_runs import KasalFlowRunsMixin
from src.services.execution.status import ExecutionStatusService
from src.utils.user_context import GroupContext

if TYPE_CHECKING:
    from src.services.execution.engine_service import KasalEngineService

# Initialize logger
crew_logger = LoggerManager.get_instance().crew

# Set to store active tasks to prevent garbage collection
_active_tasks = set()

# Global in-memory storage of executions
executions: Dict[str, Dict[str, Any]] = {}


_ServiceT = TypeVar("_ServiceT")
_RowT = TypeVar("_RowT")


def _log_config_shape(config: CrewConfig) -> None:
    crew_logger.info(f"Config has agents: {config.agents is not None}")
    crew_logger.info(f"Config has agents_yaml: {config.agents_yaml is not None}")
    crew_logger.info(f"Config has tasks: {config.tasks is not None}")
    crew_logger.info(f"Config has tasks_yaml: {config.tasks_yaml is not None}")


def _log_yaml_entry(kind: str, entry_id: str, entry: object) -> None:
    crew_logger.info(f"Processing {kind} from YAML - key: {entry_id}")
    keys = list(entry.keys()) if isinstance(entry, dict) else "not a dict"
    crew_logger.info(f"{kind.capitalize()} config keys: {keys}")


def _log_knowledge_sources(agent_id: str, sources: Sequence[object]) -> None:
    crew_logger.info(f"Agent {agent_id} has {len(sources)} knowledge_sources from YAML")
    for idx, source in enumerate(sources):
        crew_logger.info(f"  Knowledge source {idx}: {source}")


async def _row_for_run(
    lookup: Callable[
        [_ServiceT, Optional[str], Optional[GroupContext], logging.Logger],
        Awaitable[Optional[_RowT]],
    ],
    service: _ServiceT,
    row_id: str,
    group_context: Optional[GroupContext],
    kind: str,
) -> Optional[_RowT]:
    """The stored row a YAML entry names, group-checked; None on a miss or error.

    The id is the caller's, so the read is group-checked; a miss (absent, or
    another workspace's) skips the fill-in and the run goes on with the payload.
    There is no name fallback: a name is not unique across workspaces.
    """
    try:
        return await lookup(service, row_id, group_context, crew_logger)
    except Exception as e:
        crew_logger.debug(f"Could not fetch {kind} by ID {row_id}: {e}")
        return None


def _fill_agent_from_row(
    agent_id: str, agent_config: dict[str, object], db_agent: Agent
) -> None:
    try:
        crew_logger.info(f"Found agent {agent_id} in database")
        apply_llm_overrides(agent_config, db_agent)
        fill_tool_configs("agent", agent_id, agent_config, db_agent)
    except Exception as e:
        crew_logger.debug(f"Could not fetch agent {agent_id} from database: {e}")


def _fill_task_from_row(
    task_id: str, task_config: dict[str, object], db_task: Task
) -> None:
    # llm_guardrail is NOT injected from the database here. The frontend
    # controls whether llm_guardrail is active via the user's toggle; if
    # enabled, it is sent in tasks_yaml. The DB stores it as a UI suggestion.
    try:
        crew_logger.info(f"Found task {task_id} in database")
        fill_tool_configs("task", task_id, task_config, db_task)
    except Exception as e:
        crew_logger.debug(f"Could not fetch task {task_id} from database: {e}")


async def _agents_from_yaml(
    config: CrewConfig, group_context: Optional[GroupContext]
) -> list[dict[str, object]]:
    """The YAML agents, each filled in from its stored row (by the agent_<uuid> key).

    A failed database read keeps the YAML as it is. The list is rebuilt from
    the YAML then, not appended to: appending put every agent read before the
    failure into the run twice.
    """
    agents_list: list[dict[str, object]] = []
    try:
        async with routed_scoped_session() as db:
            agent_service = AgentService(db)
            for agent_id, agent_config in config.agents_yaml.items():
                _log_yaml_entry("agent", agent_id, agent_config)
                if "id" not in agent_config:
                    agent_config["id"] = agent_id
                if "knowledge_sources" in agent_config:
                    _log_knowledge_sources(
                        agent_id, agent_config.get("knowledge_sources", [])
                    )
                db_agent_id = agent_config.get(
                    "id", agent_config.get("db_id", agent_id)
                )
                db_agent = await _row_for_run(
                    agent_for_run,
                    agent_service,
                    db_agent_id.removeprefix("agent_").removeprefix("agent-"),
                    group_context,
                    "agent",
                )
                if db_agent:
                    _fill_agent_from_row(agent_id, agent_config, db_agent)
                agents_list.append(agent_config)
    except Exception as e:
        crew_logger.error(f"Error fetching agent data from database: {e}")
        agents_list = with_yaml_ids(config.agents_yaml)
    return agents_list


async def _tasks_from_yaml(
    config: CrewConfig, group_context: Optional[GroupContext]
) -> list[dict[str, object]]:
    """The YAML tasks, filled in like agents: by the id in the task_<uuid> key,
    from the run's workspace only, with no name fallback; a miss leaves the
    payload as it is, and a failed read keeps the YAML (each task once)."""
    tasks_list: list[dict[str, object]] = []
    try:
        async with routed_scoped_session() as db:
            task_service = TaskService(db)
            for task_id, task_config in config.tasks_yaml.items():
                _log_yaml_entry("task", task_id, task_config)
                if "id" not in task_config:
                    task_config["id"] = task_id
                db_task_id = task_config.get("id", task_config.get("db_id", task_id))
                db_task = await _row_for_run(
                    task_for_run,
                    task_service,
                    db_task_id.removeprefix("task_").removeprefix("task-"),
                    group_context,
                    "task",
                )
                if db_task:
                    _fill_task_from_row(task_id, task_config, db_task)
                tasks_list.append(task_config)
    except Exception as e:
        crew_logger.error(f"Error fetching task data from database: {e}")
        tasks_list = with_yaml_ids(config.tasks_yaml)
    return tasks_list


async def _agents_for_run(
    config: CrewConfig, group_context: Optional[GroupContext]
) -> list[dict[str, object]]:
    """YAML agents (filled in from the database) first, else the node array."""
    if config.agents_yaml and isinstance(config.agents_yaml, dict):
        return await _agents_from_yaml(config, group_context)
    if config.agents and isinstance(config.agents, list):
        crew_logger.info(f"Using agents array with {len(config.agents)} agents")
        return config.agents
    crew_logger.warning("No agents found in config")
    return []


async def _tasks_for_run(
    config: CrewConfig, group_context: Optional[GroupContext]
) -> list[dict[str, object]]:
    """YAML tasks (filled in from the database) first, else the node array."""
    if config.tasks_yaml and isinstance(config.tasks_yaml, dict):
        return await _tasks_from_yaml(config, group_context)
    if config.tasks and isinstance(config.tasks, list):
        crew_logger.info(f"Using tasks array with {len(config.tasks)} tasks")
        return config.tasks
    crew_logger.warning("No tasks found in config")
    return []


def _run_name_for(execution_id: str) -> object:
    """The run name recorded in memory for this execution, if any."""
    if execution_id not in executions:
        crew_logger.warning(
            f"Execution {execution_id} not found in memory, executions keys: {list(executions.keys())}"
        )
        return None
    run_name = executions[execution_id].get("run_name")
    crew_logger.info(
        f"Found execution {execution_id} in memory with run_name: {run_name}"
    )
    return run_name


def _crew_execution_config(
    execution_id: str,
    config: CrewConfig,
    agents: list[dict[str, object]],
    tasks: list[dict[str, object]],
    group_context: Optional[GroupContext],
) -> dict[str, object]:
    """The dictionary the engine runs a crew from."""
    run_name = _run_name_for(execution_id)
    # Include run_name in inputs so it's accessible throughout the execution
    inputs = config.inputs or {}
    if run_name:
        inputs["run_name"] = run_name

    execution_config: dict[str, object] = {
        "agents": agents,
        "tasks": tasks,
        "inputs": inputs,
        "reasoning": (config.reasoning if hasattr(config, "reasoning") else False),
        "model": config.model,
        "run_name": run_name,
        "execution_id": execution_id,
        "crew": crew_section(execution_id, config, inputs, run_name),
    }
    copy_run_fields(execution_config, config, execution_id)
    if group_context and group_context.group_ids and len(group_context.group_ids) > 0:
        execution_config["group_id"] = group_context.group_ids[0]
    return execution_config


class JobStatus(Enum):
    """Status of a job."""

    PENDING = "PENDING"
    PREPARING = "PREPARING"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


class KasalExecutionService(KasalFlowRunsMixin):
    """Service for managing CrewAI executions.

    The flow API lives in ``kasal_flow_runs.KasalFlowRunsMixin``.
    """

    def __init__(self) -> None:
        """
        Initialize the service.
        """
        pass

    async def prepare_and_run_crew(
        self,
        execution_id: str,
        config: CrewConfig,
        group_context: Optional[GroupContext] = None,
        session: Optional[AsyncSession] = None,
    ) -> Dict[str, Any]:
        """
        Prepare and run a crew execution.

        Args:
            execution_id: ID of the execution
            config: Configuration for the crew
            group_context: Group context for logging isolation
            session: The caller's session, handed on to the engine. The reads
                that fill the payload in use their own, which never replaces it.

        Returns:
            Dictionary with execution results
        """
        try:
            # No workspace is not a legitimate run: FAIL it (except below) rather
            # than run it with the catalog's settings and approval gates left out.
            require_run_workspace(group_context)
            crew_logger.info("Starting crew execution %s", execution_id)

            # Memory backend config is fetched from the database, not passed from the frontend
            if config.inputs:
                crew_logger.info(f"Config inputs keys: {list(config.inputs.keys())}")

            engine = await self._prepare_engine(config)
            # Wait for engine initialization to complete if it's still running
            if hasattr(engine, "_init_task") and not engine._init_task.done():
                await engine._init_task

            # No need to update status to RUNNING since it's already set during creation
            crew_logger.info(
                f"Engine prepared for execution {execution_id}, starting actual execution"
            )
            _log_config_shape(config)
            agents_list = await _agents_for_run(config, group_context)
            tasks_list = await _tasks_for_run(config, group_context)
            execution_config = _crew_execution_config(
                execution_id, config, agents_list, tasks_list, group_context
            )

            # Run the crew via the engine - this starts the execution but doesn't wait for it to complete
            # The engine will update the status to COMPLETED or FAILED when done
            await engine.run_execution(
                execution_id, execution_config, group_context, session
            )

            # Return the execution ID - do NOT update status to COMPLETED here
            # as the execution is running asynchronously and will be updated by the engine
            return {
                "execution_id": execution_id,
                "status": ExecutionStatus.RUNNING.value,
            }

        except Exception as e:
            # Update status to FAILED
            await ExecutionStatusService.update_status(
                job_id=execution_id,
                status=ExecutionStatus.FAILED.value,
                message=f"Crew execution failed: {str(e)}",
            )
            raise

    async def run_light_agent_execution(
        self,
        execution_id: str,
        config: CrewConfig,
        group_context: Optional[GroupContext] = None,
        session: Optional[AsyncSession] = None,
    ) -> Dict[str, Any]:
        """Thin service-layer delegate for the "chat" (light) single-agent path.

        Mirrors how :meth:`prepare_and_run_crew` delegates the crew path to
        ``engine.run_execution``: this resolves the CrewAI engine and hands off
        to ``engine.run_light_agent_execution``. All CrewAI-specific work — agent
        build, ``Agent.kickoff_async``, and tool-activity trace emission — lives
        in the light-agent path (``paths/light_agent/light_agent_service`` —
        ``LightAgentService`` / ``run_light_agent``), keeping the service free of
        engine internals. The engine runner runs the
        agent IN-PROCESS (no subprocess spin-up) and writes its own terminal
        status, so a sub-second answer is fetchable via the REST poller even if
        the SSE listener attaches late.
        """
        # Bootstrap the DB backend for this in-process run, exactly as the crew
        # SUBPROCESS does in process_crew_executor.prepare_and_run(): activate
        # Lakebase on async_session_factory up front so every downstream
        # service → repository → db call (chat history, model configs, MCP
        # servers) transparently uses Lakebase. The startup swap in main.py only
        # runs if Lakebase was already enabled at boot; a detached background task
        # otherwise keeps the local SQLite factory, which is why the light agent's
        # MCP lookup silently resolved to 0. Idempotent — skips when already
        # Lakebase; keeps the engine/services/repositories free of DB-infra concerns.
        try:
            from src.db.session import async_session_factory

            if not async_session_factory.is_lakebase:
                from src.db.database_router import activate_lakebase_in_subprocess

                activated = await activate_lakebase_in_subprocess()
                crew_logger.info(
                    f"[light_agent] Lakebase activation ensured before run: {activated}"
                )
        except Exception as lb_err:  # noqa: BLE001
            crew_logger.warning(
                f"[light_agent] Lakebase activation check failed (non-fatal): {lb_err}"
            )

        engine = await self._prepare_engine(config)
        return await engine.run_light_agent_execution(
            execution_id=execution_id,
            config=config,
            group_context=group_context,
            session=session,
        )

    async def _prepare_engine(self, config: CrewConfig) -> "KasalEngineService":
        """
        Prepare the engine for execution.

        Args:
            config: Configuration for the engine

        Returns:
            Initialized engine
        """
        # Get engine from factory
        engine = await EngineFactory.get_engine(
            engine_type="kasal", initialize=True, model=config.model
        )

        if not engine:
            raise ValueError("Failed to initialize CrewAI engine")

        return engine

    async def run_crew_execution(
        self,
        execution_id: str,
        config: CrewConfig,
        group_context: Optional[GroupContext] = None,
        session: Optional[AsyncSession] = None,
    ) -> Dict[str, Any]:
        """
        Run a crew execution with the provided configuration.

        Args:
            execution_id: Unique ID for the execution
            config: Configuration for the execution
            group_context: Group context for logging isolation

        Returns:
            Dictionary with execution results
        """
        crew_logger.info(f"Running crew execution {execution_id}")

        # Create an asyncio task for executing the crew
        task = asyncio.create_task(
            self.prepare_and_run_crew(
                execution_id=execution_id,
                config=config,
                group_context=group_context,
                session=session,
            )
        )

        # Store task reference to prevent garbage collection
        _active_tasks.add(task)
        # Remove from active tasks when done
        task.add_done_callback(lambda t: _active_tasks.remove(t))

        # Store the task in memory for potential cancellation
        executions[execution_id] = {
            "task": task,
            "status": ExecutionStatus.PENDING.value,
            "created_at": datetime.utcnow(),
        }

        # Return immediate response
        return {
            "execution_id": execution_id,
            "status": ExecutionStatus.RUNNING.value,
            "message": "CrewAI execution started successfully",
        }

    @staticmethod
    def get_execution(execution_id: str) -> Optional[Dict[str, Any]]:
        """
        Get execution from in-memory storage.

        Args:
            execution_id: ID of the execution

        Returns:
            Execution dictionary or None if not found
        """
        return executions.get(execution_id)

    @staticmethod
    def add_execution_to_memory(
        execution_id: str,
        status: str,
        run_name: str,
        created_at: Optional[datetime] = None,
    ) -> None:
        """
        Add execution to in-memory storage.

        Args:
            execution_id: ID of the execution
            status: Status of the execution
            run_name: Name of the execution
            created_at: Timestamp when execution was created
        """
        executions[execution_id] = {
            "execution_id": execution_id,
            "status": status,
            "run_name": run_name,
            "created_at": created_at or datetime.utcnow(),
        }

    async def update_execution_status(
        self,
        execution_id: str,
        status: ExecutionStatus,
        message: str,
        result: Any = None,
    ) -> None:
        """
        Update execution status in memory and database.

        Args:
            execution_id: ID of the execution
            status: New execution status
            message: Status message
            result: Execution result
        """
        # Update in-memory execution status
        if execution_id in executions:
            executions[execution_id]["status"] = status.value
            executions[execution_id]["message"] = message
            if result:
                executions[execution_id]["result"] = result

        # Update database through ExecutionStatusService
        await ExecutionStatusService.update_status(
            job_id=execution_id, status=status.value, message=message, result=result
        )

        # Clean up in-memory entry once terminal status is persisted to DB
        # This also releases the asyncio.Task reference, allowing GC of the coroutine
        terminal_statuses = {
            ExecutionStatus.COMPLETED,
            ExecutionStatus.FAILED,
            ExecutionStatus.STOPPED,
            ExecutionStatus.CANCELLED,
            ExecutionStatus.REJECTED,
        }
        if status in terminal_statuses:
            executions.pop(execution_id, None)
            crew_logger.debug(
                f"Cleaned up in-memory execution entry for {execution_id}"
            )

    async def cancel_execution(self, execution_id: str) -> bool:
        """
        Cancel a running execution.

        Args:
            execution_id: ID of the execution to cancel

        Returns:
            Boolean indicating success
        """
        crew_logger.info(f"Cancelling execution {execution_id}")

        # Check if execution exists in memory
        if execution_id not in executions:
            crew_logger.warning(f"Execution {execution_id} not found in memory")
            return False

        # Get engine from factory
        engine = await EngineFactory.get_engine(engine_type="kasal", initialize=False)

        if not engine:
            crew_logger.error(
                f"Failed to get engine for cancelling execution {execution_id}"
            )
            return False

        # Cancel execution through engine
        return await engine.cancel_execution(execution_id)

    async def get_execution_status(self, execution_id: str) -> Optional[Dict[str, Any]]:
        """
        Get the status of an execution.

        Args:
            execution_id: ID of the execution

        Returns:
            Dictionary with execution status details
        """
        crew_logger.info(f"Getting status for execution {execution_id}")

        # Check memory first
        if execution_id in executions:
            memory_status = executions[execution_id]["status"]

            # If terminal status, just return from memory
            if memory_status in [
                ExecutionStatus.COMPLETED.value,
                ExecutionStatus.FAILED.value,
                ExecutionStatus.CANCELLED.value,
            ]:
                return executions[execution_id]

        # Get engine from factory
        engine = await EngineFactory.get_engine(engine_type="kasal", initialize=False)

        if not engine:
            crew_logger.error(
                f"Failed to get engine for execution status {execution_id}"
            )
            return None

        # Get status from engine
        return await engine.get_execution_status(execution_id)
