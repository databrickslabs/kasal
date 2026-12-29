"""
Crew preparation module for CrewAI engine.

This module handles the preparation and configuration of CrewAI agents and tasks.
"""

import asyncio
from typing import Any, Dict, List, Mapping, Optional, Tuple

from src.core.logger import LoggerManager
from src.services.agent_builder import task_wiring
from src.services.agent_builder.agent_adapter import create_agent
from src.services.agent_builder.agent_lookup import find_agent_by_reference
from src.services.agent_builder.crew_agent_config import (
    apply_crew_reasoning,
    apply_task_mcp_servers,
    dedupe_agent_task_tools,
)
from src.services.agent_builder.crew_construction import construct_crew
from src.services.agent_builder.crew_memory_wiring import (
    log_memory_summary,
    wire_crew_memory,
)
from src.services.agent_builder.task_adapter import is_data_missing
from src.services.agent_builder.task_wiring import TaskConfig, WiredTask
from src.services.execution.config.crew_config_builder import CrewConfigBuilder
from src.services.execution.config.embedder_config_builder import EmbedderConfigBuilder
from src.services.execution.config.manager_config_builder import ManagerConfigBuilder
from src.services.execution.harnesses import active_harness

# Import new service classes
from src.services.memory.run.crew_memory import CrewMemoryService

logger = LoggerManager.get_instance().crew


def validate_crew_config(config: Dict[str, Any]) -> bool:
    """
    Validate crew configuration

    Args:
        config: Crew configuration dictionary

    Returns:
        True if configuration is valid
    """
    # Simple validation - check required sections
    required_sections = ["agents", "tasks"]
    for section in required_sections:
        if section not in config or not config[section]:
            logger.error(f"Missing or empty required section: {section}")
            return False

    return True


def handle_crew_error(e: Exception, message: str) -> None:
    """
    Handle crew-related errors

    Args:
        e: Exception that occurred
        message: Base error message
    """
    error_msg = f"{message}: {str(e)}"
    logger.error(error_msg, exc_info=True)


async def process_crew_output(result: Any) -> Dict[str, Any]:
    """
    Process crew execution output

    Args:
        result: Raw output from crew execution

    Returns:
        Processed output dictionary
    """
    try:
        if isinstance(result, dict):
            return result
        elif hasattr(result, "raw"):
            # CrewAI result object with raw attribute
            return {"result": result.raw, "type": "crew_result"}
        else:
            # Convert any other result to string
            return {"result": str(result), "type": "processed"}
    except Exception as e:
        logger.error(f"Error processing crew output: {e}")
        return {"error": f"Failed to process output: {str(e)}"}


def _preview(description: object) -> object:
    """A task description cut to 40 characters, for a log line."""
    if isinstance(description, str) and len(description) > 40:
        return description[:40] + "..."
    return description


class CrewPreparation:
    """Handles the preparation of CrewAI agents and tasks"""

    def __init__(
        self,
        config: Dict[str, Any],
        tool_service: Any = None,
        tool_factory: Any = None,
        user_token: Optional[str] = None,
    ) -> None:
        """
        Initialize the CrewPreparation class

        Args:
            config: Configuration dictionary containing crew setup
            tool_service: Tool service instance for resolving tool IDs
            tool_factory: Tool factory for creating tool instances
            user_token: Optional user access token for OBO authentication
        """
        self.config = config
        # Annotated `Any`, not `Agent`/`Task`/`Crew`: which runtime these are is
        # the active engine's answer, and naming one engine's class here would be
        # a type that is wrong half the time.
        self.agents: Dict[str, Any] = {}
        self.tasks: List[Any] = []
        self.crew: Optional[Any] = None
        self.tool_service = tool_service
        self.tool_factory = tool_factory
        self.user_token = user_token  # Store user token for OBO auth
        self.custom_embedder = None
        self.embedder_config = None
        # Group agent list cache: the UUID lookup runs once PER agent in the
        # crew; without this, every agent re-fetched and re-decrypted the
        # ENTIRE group agent table (O(crew_agents x group_agents) DB load).
        self._group_agents_cache: Optional[list] = None

        # Log the configuration to debug memory backend
        logger.info(f"[CrewPreparation.__init__] Config keys: {list(config.keys())}")
        if "memory_backend_config" in config:
            logger.info(
                f"[CrewPreparation.__init__] Memory backend config found, keys: {sorted(config['memory_backend_config'] or {})}"
            )

    async def prepare(self) -> bool:
        """
        Prepare the crew by creating agents and tasks

        Returns:
            bool: True if preparation was successful
        """
        try:
            # Validate configuration
            if not validate_crew_config(self.config):
                logger.error("Invalid crew configuration")
                return False

            # Normalize agent/task tool placement BEFORE building anything.
            self._dedupe_agent_task_tools()

            # Create agents
            if not await self._create_agents():
                logger.error("Failed to create agents")
                return False

            # Create tasks
            if not await self._create_tasks():
                logger.error("Failed to create tasks")
                return False

            # Create crew
            if not await self._create_crew():
                logger.error("Failed to create crew")
                return False

            logger.info("Crew preparation completed successfully")
            return True

        except Exception as e:
            handle_crew_error(e, "Error during crew preparation")
            return False

    def _find_agent_by_reference(self, agent_reference: str) -> Optional[Any]:
        """The built agent a task's reference names (see ``agent_lookup``)."""
        return find_agent_by_reference(
            self.agents, self.config.get("agents", []), agent_reference
        )

    def _dedupe_agent_task_tools(self) -> None:
        """Strip an agent's tool when the SAME tool is also on a task it runs.

        The task-level instance carries the task's configuration; see
        ``crew_agent_config.dedupe_agent_task_tools`` for the guard that keeps
        tools a tool-less task inherits.
        """
        dedupe_agent_task_tools(self.config)

    async def _create_agents(self) -> bool:
        """
        Create all agents defined in the configuration, with MCP tools based on their assigned tasks

        Returns:
            bool: True if all agents were created successfully
        """
        try:
            # Use MCP integration to collect agent MCP requirements
            from src.services.tools.mcp_integration import MCPIntegration

            agent_mcp_requirements = (
                await MCPIntegration.collect_agent_mcp_requirements(self.config)
            )

            for i, agent_config in enumerate(self.config.get("agents", [])):
                # Use the agent's 'name' if present, then 'id', then 'role', or generate a name if none exist
                agent_name = agent_config.get(
                    "name",
                    agent_config.get("id", agent_config.get("role", f"agent_{i}")),
                )
                config_agent_id = agent_config.get("id", agent_name)

                # CRITICAL FIX: Look up the actual Kasal agent UUID from database using AgentService
                # The config agent_id is the CrewAI agent name, but we need the Kasal agent UUID for vector search
                kasal_agent_id = await self._lookup_kasal_agent_uuid_via_service(
                    agent_config, config_agent_id
                )
                agent_id = kasal_agent_id if kasal_agent_id else config_agent_id

                # Debug logging to track agent ID resolution for knowledge source access control
                logger.info(
                    f"[CrewPreparation] Agent {i}: name='{agent_name}', config_id='{config_agent_id}'"
                )
                logger.info(
                    f"[CrewPreparation] Agent {i}: kasal_agent_id='{kasal_agent_id}', final_agent_id='{agent_id}'"
                )
                logger.info(
                    f"[CrewPreparation] Agent {i}: Will use agent_id '{agent_id}' for knowledge source access control"
                )

                # Log agent configuration to debug knowledge_sources
                logger.info(
                    f"[CrewPreparation] Processing agent {agent_name} with config keys: {list(agent_config.keys())}"
                )
                if "knowledge_sources" in agent_config:
                    ks = agent_config["knowledge_sources"]
                    logger.info(
                        f"[CrewPreparation] Agent {agent_name} has {len(ks)} knowledge_sources: {ks}"
                    )
                else:
                    logger.debug(
                        f"[CrewPreparation] Agent {agent_name} has NO knowledge_sources"
                    )

                # Try the Kasal UUID, the config id and the name: the requirements
                # are keyed by the config-level reference (e.g. "agent_agent-xxx").
                apply_task_mcp_servers(
                    agent_config,
                    agent_mcp_requirements,
                    (agent_id, config_agent_id, agent_name),
                    agent_name,
                )
                apply_crew_reasoning(
                    agent_config, self.config.get("crew", {}), agent_name
                )

                agent = await create_agent(
                    agent_key=agent_name,
                    agent_config=agent_config,
                    tool_service=self.tool_service,
                    tool_factory=self.tool_factory,
                    config=self.config,  # Pass the full config for execution_id and group_id
                    agent_id=agent_id,  # Pass Kasal agent UUID for knowledge source access control
                )
                if not agent:
                    logger.error(f"Failed to create agent: {agent_name}")
                    return False

                # NOTE: knowledge_sources handling removed - we now use DatabricksKnowledgeSearchTool directly
                # The tool is configured via agent.tools, not agent.knowledge_sources

                # Store the agent with the agent_name as key
                self.agents[agent_name] = agent
                logger.info(f"Created agent: {agent_name}")
            return True
        except Exception as e:
            handle_crew_error(e, "Error creating agents")
            return False

    async def _create_tasks(self) -> bool:
        """Create a Task for every configured task, then wire them together.

        Two passes: build every task, then point each at the tasks its context
        names (a reference may name a task that comes later). A parallel crew
        with more than one async task then gets a join task at the end.

        Returns:
            bool: True if all tasks were created successfully
        """
        try:
            from src.services.agent_builder.task_adapter import create_task

            tasks = self.config.get("tasks", [])
            process = task_wiring.crew_process(self.config)
            execution_name = task_wiring.execution_name(self.config)
            built: List[Tuple[str, TaskConfig, WiredTask]] = []
            tasks_by_id: Dict[str, WiredTask] = {}

            for index, task_config in enumerate(tasks):
                picked = self._task_agent(task_config)
                if picked is None:
                    logger.error("No agents available for tasks")
                    return False
                agent_name, agent = picked
                if index == 0:
                    await self._nudge_knowledge_search(task_config, agent_name)

                task_name = str(task_config.get("name", f"task_{len(self.tasks)}"))
                task_id = str(task_config.get("id", task_name))
                refs = task_wiring.take_context(task_config, multi_task=len(tasks) > 1)
                if refs:
                    logger.info(
                        "Saved context references for task %s: %s", task_name, refs
                    )
                self._apply_crew_process(task_config, task_name, process)

                task = await create_task(
                    task_key=task_name,
                    task_config=task_config,
                    agent=agent,
                    config=self.config,
                    tool_service=self.tool_service,
                    tool_factory=self.tool_factory,
                    execution_name=execution_name,
                )
                # Tools stay on the task. A vLLM workaround once copied them onto
                # the agent, which leaked them into every later task of that agent
                # (run 2d7133e2: a task configured with no tools made three
                # PerplexityTool calls). The engine passes a task's tools straight
                # into the LLM call, so nothing needs the agent to hold them.
                self.tasks.append(task)
                tasks_by_id[task_id] = task
                built.append((task_id, task_config, task))
                logger.info("Created task: %s for agent: %s", task_name, agent_name)

            self._resolve_contexts(built, tasks_by_id)
            self._join_parallel_tasks()
            return True
        except Exception as e:
            handle_crew_error(e, "Error creating tasks")
            return False

    def _task_agent(
        self, task_config: Mapping[str, object]
    ) -> Optional[Tuple[str, object]]:
        """The agent a task names, else the first agent; None when there is none.

        The name returned is the one the task gave, so later logs show what the
        configuration asked for.
        """
        reference = task_config.get("agent")
        agent_name = str(reference) if reference else "unknown"
        agent = self._find_agent_by_reference(agent_name)
        if agent:
            return agent_name, agent
        if not self.agents:
            return None
        fallback_name, agent = next(iter(self.agents.items()))
        logger.warning(
            "Invalid agent '%s' specified for task. Using '%s' instead.",
            agent_name,
            fallback_name,
        )
        return agent_name, agent

    async def _nudge_knowledge_search(
        self, task_config: TaskConfig, agent_name: str
    ) -> None:
        """Make the first task's agent call the knowledge search before answering.

        Only for a task that already has DatabricksKnowledgeSearchTool. The tool
        can be listed by name or by any of its ids (the seed registers 36, a
        dispatcher-generated crew may reference a duplicate row such as 83), so
        ids are resolved to names first. Weaker models (Haiku) skip the tool
        without the nudge while Opus calls it unprompted, so a missed nudge looks
        like a model bug.
        """
        task_tools = task_wiring.task_tool_refs(task_config)
        resolved_names: List[str] = []
        if task_tools and self.tool_service:
            from src.services.execution.kernel.tool_helpers import (
                resolve_tool_ids_to_names,
            )

            # Logs and blanks any id it cannot resolve; it does not raise.
            resolved_names = await resolve_tool_ids_to_names(
                task_tools, self.tool_service
            )
        if not task_wiring.has_knowledge_tool(task_tools, resolved_names):
            return
        files = task_wiring.knowledge_files(
            self.config.get("agents") or [], task_config.get("agent", "")
        )
        if task_wiring.prepend_knowledge_nudge(task_config, files):
            logger.info(
                "[CrewPreparation] Injected STRONG knowledge-search requirement with "
                "%d files into first task '%s' for agent '%s'",
                len(files),
                task_config.get("name", "first_task"),
                agent_name,
            )

    def _apply_crew_process(
        self, task_config: TaskConfig, task_name: str, process: str
    ) -> None:
        """Set ``async_execution`` from the crew's process, before the task is built.

        create_task reads the value from ``task_config``, so it has to land there.
        A stored value that disagrees is logged, so an old crew's change in
        behaviour can be traced.
        """
        is_async = task_wiring.runs_async(task_config, process)
        stored_async = bool(task_config.get("async_execution", False))
        if stored_async != is_async:
            has_context = "_context_refs" in task_config
            logger.info(
                "Task '%s': async_execution %s -> %s (crew process '%s', %s context)",
                task_name,
                stored_async,
                is_async,
                process or "sequential",
                "has" if has_context else "no",
            )
        task_config["async_execution"] = is_async
        if is_async:
            logger.info(
                "Task '%s' has async_execution=True - will run in parallel", task_name
            )
        logger.info("Task '%s' async_execution setting: %s", task_name, is_async)

    def _resolve_contexts(
        self,
        built: List[Tuple[str, TaskConfig, WiredTask]],
        tasks_by_id: Dict[str, WiredTask],
    ) -> None:
        """Point each task at the Task objects its context references name."""
        for task_id, task_config, task in built:
            refs = task_wiring.saved_context_refs(task_config)
            if refs is None:
                continue
            context_tasks: List[WiredTask] = []
            for ref in refs:
                found = task_wiring.find_task(ref, tasks_by_id)
                if found is None:
                    logger.warning(
                        "Could not resolve context reference '%s' for task %s",
                        ref,
                        task_id,
                    )
                else:
                    context_tasks.append(found)
            if context_tasks:
                logger.info(
                    "Setting context for task %s to %d Task objects",
                    task_id,
                    len(context_tasks),
                )
                task.context = context_tasks
            else:
                logger.warning(
                    "No context tasks could be resolved for task %s", task_id
                )

    def _join_parallel_tasks(self) -> None:
        """Let a crew's async tasks run together, then join them in one sync task.

        Both runtimes require a crew to end with at most one async task. So every
        async task keeps running async with no context (a context would make it
        wait), and a minimal sync task that reads all of them closes the crew.
        """
        async_tasks = [t for t in self.tasks if getattr(t, "async_execution", False)]
        if len(async_tasks) <= 1:
            return
        logger.info(
            "Found %d async tasks - configuring for parallel execution",
            len(async_tasks),
        )
        for async_task in async_tasks:
            if getattr(async_task, "context", None):
                logger.info(
                    "Removing context from async task to enable parallel execution"
                )
                async_task.context = None
        self.tasks.append(
            active_harness().build_task(
                description="Return the combined outputs from the parallel tasks.",
                expected_output="The outputs from all parallel tasks.",
                agent=async_tasks[-1].agent,
                context=async_tasks,
                async_execution=False,
            )
        )
        previews = [_preview(getattr(t, "description", "unknown")) for t in async_tasks]
        logger.info("  %d tasks will run in PARALLEL: %s", len(async_tasks), previews)
        logger.info(
            "  Added completion task to collect results and satisfy CrewAI validation"
        )

    async def _create_crew(self) -> bool:
        """
        Create the crew with all prepared agents and tasks.
        Refactored to use specialized service classes.

        Returns:
            bool: True if crew was created successfully
        """
        try:
            # Initialize builders and services
            config_builder = CrewConfigBuilder(self.config)
            memory_service = CrewMemoryService(self.config, self.user_token)
            embedder_builder = EmbedderConfigBuilder(self.config, self.user_token)
            manager_builder = ManagerConfigBuilder(
                self.config, self.tool_service, self.tool_factory, self.user_token
            )

            # 1. Determine crew memory and process type
            default_crew_memory = config_builder.determine_crew_memory_setting()
            process_type = config_builder.determine_process_type()

            # 2. Build base crew kwargs
            crew_kwargs = config_builder.build_base_crew_kwargs(
                agents=list(self.agents.values()),
                tasks=self.tasks,
                process_type=process_type,
                default_crew_memory=default_crew_memory,
            )

            # 3. Configure manager (hierarchical/sequential)
            crew_kwargs = await manager_builder.configure_manager(
                crew_kwargs, process_type
            )

            # 4. Configure embedder
            (
                crew_kwargs,
                custom_embedder,
                embedder_config,
            ) = await embedder_builder.configure_embedder(crew_kwargs)
            self.custom_embedder = custom_embedder
            self.embedder_config = embedder_config

            # 5-8. Memory backend, storage directory and unified memory
            memory = await wire_crew_memory(
                crew_kwargs, memory_service, config_builder, custom_embedder
            )
            crew_kwargs = memory.crew_kwargs

            # 9. Add optional parameters
            crew_kwargs = config_builder.add_optional_parameters(crew_kwargs)
            crew_kwargs = await config_builder.add_llm_parameters(crew_kwargs)

            # 10. Handle memory disabling
            if memory.disable_memory:
                crew_kwargs = config_builder.disable_memory_completely(crew_kwargs)

            # 11. Log configuration
            config_builder.log_memory_configuration(crew_kwargs, memory.backend_config)
            log_memory_summary(crew_kwargs, memory.backend_config)

            # 12. No provider key goes into os.environ (LLMManager passes each).

            # 13. Create the crew, dropping kwargs the engine version rejects.
            # knowledge_sources is not used: DatabricksKnowledgeSearchTool is.
            self.crew = construct_crew(active_harness(), crew_kwargs)

            if not self.crew:
                logger.error("Failed to create crew")
                return False

            # SECURITY: Run all assembly-time security checks via the shared helper.
            # Covers: spotlighting wrappers, crew-wide trifecta, per-task trifecta,
            # mixed-task anti-pattern, and destructive-tool detection.
            # The same function is called by flow_methods.py so both execution paths
            # get identical protection.
            try:
                from src.services.security.tool_capability_manifest import (
                    run_crew_security_checks as _run_security_checks,
                )

                _run_security_checks(
                    self.crew,
                    context=f"crew with {len(self.crew.tasks)} task(s)",
                )
            except Exception as _sec_err:
                logger.debug("[SECURITY] Crew security checks skipped: %s", _sec_err)

            # 16. Set crew references and attach trace context (memory + tools).
            # The attach sequence is shared with the flow path via
            # attach_execution_trace_context; pass our existing service so
            # exec_id/group_id come from its config. set_crew_reference_on_memory
            # stays crew-only (no flow equivalent).
            memory_service.set_crew_reference_on_memory(self.crew)
            from src.services.execution.kernel.trace_context import (
                attach_execution_trace_context,
            )

            attach_execution_trace_context(
                self.crew, crew_kwargs, service=memory_service
            )

            logger.info("Created crew successfully")
            return True

        except Exception as e:
            handle_crew_error(e, "Error creating crew")
            return False

    async def execute(self) -> Dict[str, Any]:
        """
        Execute the prepared crew

        Returns:
            Dict[str, Any]: Results from crew execution
        """
        if not self.crew:
            logger.error("Cannot execute crew: crew not prepared")
            return {"error": "Crew not prepared"}

        try:
            # ── Memory wiring — the engine's context_providers/output_sinks
            # seams. Recall: a context provider runs at each task's context
            # assembly (query = description + runtime context tail). Persist:
            # an output sink fires for every completed task, fire-and-forget.
            from src.services.memory.run.persist import make_memory_output_sink
            from src.services.memory.run.recall import (
                make_memory_context_provider,
                request_from_inputs,
            )

            # Through the binding: `crew.memory` means different things per
            # engine (the CrewAI one forces the field False so CrewAI's own
            # store never initialises), and reading it directly is how a crew
            # ends up configured for memory but silently wired to none.
            engine = active_harness()
            crew_memory = engine.crew_memory(self.crew)
            # The run's request leads the recall query — see the provider's
            # docstring for why a saved crew cannot discriminate without it.
            memory_provider = make_memory_context_provider(
                crew_memory, request_from_inputs(self.config.get("inputs"))
            )
            memory_sink = make_memory_output_sink(
                crew_memory, execution_id=self.config.get("execution_id")
            )
            engine.wire_memory(self.crew, provider=memory_provider, sink=memory_sink)
            if memory_provider is not None or memory_sink is not None:
                logger.info("Memory recall provider + persist sink attached to crew")

            # Execute the crew. Use the async kickoff: the engine raises if a
            # synchronous ``kickoff()`` is invoked from within a running event loop.
            try:
                result = await self.crew.kickoff_async()
            finally:
                # Drain in-flight memory writes so the final task's save (and
                # its "Memory Write" trace span) survives process teardown,
                # then run the bounded LLM-free dedupe pass.
                from src.services.memory.maintenance.passes import (
                    run_memory_maintenance,
                )
                from src.services.memory.run.persist import flush_memory_writes

                await asyncio.to_thread(flush_memory_writes, 15.0)
                await asyncio.to_thread(run_memory_maintenance, crew_memory)

            # Process the output
            processed_output = await process_crew_output(result)

            # Check if data is missing
            if is_data_missing(processed_output):
                logger.warning("Crew execution completed but data may be missing")

            return processed_output

        except Exception as e:
            handle_crew_error(e, "Error during crew execution")
            return {"error": str(e)}

    async def _lookup_kasal_agent_uuid_via_service(
        self, agent_config: Dict[str, Any], config_agent_id: str
    ) -> Optional[str]:
        """
        Look up the actual Kasal agent UUID from the database using AgentService.

        This is critical for knowledge source access control - we need to use the same
        agent ID that the task search will use, which is the Kasal agent UUID from the database,
        not the CrewAI agent name from the configuration.

        Args:
            agent_config: Agent configuration from CrewAI config
            config_agent_id: Agent ID from config (usually CrewAI agent name)

        Returns:
            Kasal agent UUID from database, or None if not found
        """
        try:
            # Fetch the group's agents ONCE per preparation and reuse for every
            # agent in the crew (previously each agent re-fetched the whole
            # group table, including tool_config decryption per row).
            if self._group_agents_cache is None:
                from src.db.session import routed_scoped_session
                from src.services.catalog.agents import AgentService
                from src.utils.user_context import GroupContext

                group_id = self.config.get("group_id", "default")
                async with routed_scoped_session() as session:
                    agent_service = AgentService(session)
                    group_context = GroupContext(group_ids=[group_id])
                    self._group_agents_cache = await agent_service.find_by_group(
                        group_context
                    )
                logger.info(
                    f"[CrewPreparation] Cached {len(self._group_agents_cache)} group "
                    f"agents for UUID lookups (group '{group_id}')"
                )

            agents = self._group_agents_cache

            # Try to match by various criteria
            agent_role = agent_config.get("role", "")
            agent_name = agent_config.get("name", "")

            for db_agent in agents:
                # Try exact matches first
                if (
                    db_agent.role == agent_role
                    or db_agent.name == agent_name
                    or str(db_agent.id) == config_agent_id
                ):
                    logger.info(
                        f"[CrewPreparation] Found matching agent: UUID={db_agent.id}, role='{db_agent.role}', name='{db_agent.name}'"
                    )
                    return str(db_agent.id)

            # No exact match: log a BOUNDED summary. Dumping the whole group
            # table (up to hundreds of rows) at INFO cost ~60KB of log + the
            # same again copied into execution_logs, per failed lookup.
            sample = ", ".join(f"{db_agent.role!r}" for db_agent in agents[:3])
            logger.warning(
                f"[CrewPreparation] No matching agent found for config_id='{config_agent_id}' "
                f"(role='{agent_role}', name='{agent_name}') among {len(agents)} group agents; "
                f"sample roles: [{sample}]"
            )

            return None

        except Exception as e:
            logger.error(f"[CrewPreparation] Error looking up Kasal agent UUID: {e}")
            return None

    def cleanup(self) -> None:
        """
        Cleanup method to restore original environment settings.
        This should be called when done with the crew to restore the original storage directory.
        """
        if hasattr(self, "_original_storage_dir"):
            import os

            if self._original_storage_dir is not None:
                os.environ["CREWAI_STORAGE_DIR"] = self._original_storage_dir
                logger.info(
                    f"Restored original CREWAI_STORAGE_DIR: {self._original_storage_dir}"
                )
            elif "CREWAI_STORAGE_DIR" in os.environ:
                # If there was no original value, remove the environment variable
                del os.environ["CREWAI_STORAGE_DIR"]
                logger.info("Removed CREWAI_STORAGE_DIR environment variable")
