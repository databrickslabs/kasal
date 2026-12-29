"""
Flow builder module for CrewAI flow execution.

This module handles the building of CrewAI flows from configuration.

ARCHITECTURE:
This module orchestrates flow building using several specialized sub-modules:
- flow_config.py: MCP requirements collection from flow tasks
- flow_processors.py: Processing of starting points, listeners, and routers
- flow_methods.py: Dynamic method creation for flow execution
- flow_class_state.py: the flow class's state model, persistence and base members
- flow_crew_methods.py / flow_gate_methods.py / flow_router_methods.py: the
  crew, HITL gate and router methods, collected on a FlowAssembly

The FlowBuilder class coordinates these modules to construct complete CrewAI flows.
"""

import json
from typing import Any, Dict, List, Optional

from src.core.logger import LoggerManager
from src.services.execution.kernel.execution_callback import create_execution_callbacks
from src.services.flow_builder.checkpoint_skip import (
    CrewSkipPolicy,
)
from src.services.flow_builder.crew_sequence import (
    sequences_by_method,
)
from src.services.flow_builder.modules.crew_completion import track_completion
from src.services.flow_builder.modules.flow_assembly import (
    FlowAssembly,
    default_start_method,
)
from src.services.flow_builder.modules.flow_class_state import (
    base_class_members,
    config_records,
    flow_class_settings,
    with_persistence,
)

# Import new modular components
from src.services.flow_builder.modules.flow_config import FlowConfigManager
from src.services.flow_builder.modules.flow_crew_methods import (
    add_listener_methods,
    add_starting_point_methods,
)
from src.services.flow_builder.modules.flow_gate_methods import add_gate_node_methods
from src.services.flow_builder.modules.flow_methods import (
    FlowMethodFactory,
)
from src.services.flow_builder.modules.flow_processors import FlowProcessorManager
from src.services.flow_builder.modules.flow_router_methods import add_router_methods
from src.services.flow_builder.modules.router_dependencies import (
    build_crew_to_method,
    validate_router_upstreams,
)
from src.services.flow_builder.runtime import Flow as CrewAIFlow

# The @persist decorator is available since CrewAI 0.98.0
# Import: from crewai.flow.persistence import persist
# Usage: @persist() at class level or method level for state checkpointing


# Initialize logger - use flow logger for flow execution
logger = LoggerManager.get_instance().flow

_BANNER = "=" * 100


def _log_resume_request(
    resume_from_crew_sequence: Optional[int], resume_from_execution_id: Optional[str]
) -> None:
    """Say which crews a resume will skip, and where their outputs come from."""
    if resume_from_crew_sequence is not None:
        logger.info(
            "Resume from crew sequence: %s (will skip crews 1-%s, running %s onward)",
            resume_from_crew_sequence,
            resume_from_crew_sequence - 1,
            resume_from_crew_sequence,
        )
    if resume_from_execution_id is not None:
        logger.info(
            "Resume from execution ID: %s (will query traces for checkpoint data)",
            resume_from_execution_id,
        )


def _enable_persistence_if_needed(
    flow_data: Dict[str, Any], flow_config: Dict[str, Any]
) -> None:
    """Turn persistence on when the flow has something that must survive a pause.

    A checkpoint edge, a conversation, or an approval: each one resumes from
    stored state, so each one needs it written.
    """
    # Check edges for checkpoint flag and enable persistence if any edge has checkpoint=true
    # This allows checkpoint/resume functionality when users enable checkpoints on edges
    edges = flow_data.get("edges", [])
    has_checkpoint_edge = any(
        edge.get("data", {}).get("checkpoint", False) for edge in edges
    )
    # A conversational flow REQUIRES persistence — the conversation IS
    # the checkpoint. Asking for a conversation and then also having to
    # tick a per-edge checkpoint is two switches for one intent, and
    # missing the second one produces a flow that declares it holds a
    # conversation, writes nothing, and starts from scratch every turn
    # with nothing anywhere saying why.
    state_declaration = (flow_config.get("state") or {}) if flow_config else {}
    wants_conversation = bool(
        isinstance(state_declaration, dict) and state_declaration.get("conversational")
    )
    if wants_conversation and not has_checkpoint_edge:
        logger.info(
            "Flow holds a conversation, enabling persistence: its state "
            "has to survive between turns"
        )
    has_approval = any(
        (edge.get("data", {}).get("hitl") or {}).get("enabled") for edge in edges
    )
    if has_checkpoint_edge or wants_conversation or has_approval:
        if has_checkpoint_edge:
            logger.info("Found edge(s) with checkpoint=true, enabling flow persistence")
        # Ensure persistence config exists and is enabled
        if "persistence" not in flow_config:
            flow_config["persistence"] = {}
        flow_config["persistence"]["enabled"] = True
        flow_config["persistence"]["level"] = "flow"


def _log_starting_task_ids(
    starting_points: List[Dict[str, Any]], all_tasks: Dict[str, Any]
) -> None:
    """Log the task ids the starting points name, and whether each was built.

    Starting points can be:
    1. Simple format: {"taskId": "...", "crewId": "..."}
    2. Node format: {"nodeType": "crewNode", "nodeData": {"allTasks": [...]}}
    3. Node format: {"nodeType": "agentNode", "nodeData": {"taskId": "..."}}
    """
    extracted_task_ids = []
    for i, sp in enumerate(starting_points):
        logger.info("Starting point %d type: %s", i, sp.get("nodeType", "simple"))

        node_type = sp.get("nodeType")
        if node_type == "crewNode":
            # For crew nodes, extract tasks from allTasks
            node_data = sp.get("nodeData", {})
            for task in node_data.get("allTasks", []):
                task_id = task.get("id")
                if task_id:
                    extracted_task_ids.append(task_id)
                    logger.info("  ✅ Extracted task ID from crewNode: %s", task_id)
        elif node_type == "agentNode":
            # Agent nodes don't have tasks, skip them
            logger.info("  ⏭️  Skipping agentNode (no tasks)")
        else:
            # Simple format - try to get taskId directly
            task_id = sp.get("taskId") or sp.get("task_id")
            if task_id:
                extracted_task_ids.append(task_id)
                logger.info("  ✅ Extracted task ID from simple format: %s", task_id)

    logger.info(
        "Extracted %d task IDs from starting points: %s",
        len(extracted_task_ids),
        extracted_task_ids,
    )
    for task_id in extracted_task_ids:
        if task_id in all_tasks:
            logger.info("  ✅ Task %s found in all_tasks", task_id)
        else:
            logger.error("  ❌ Task %s NOT found in all_tasks!", task_id)
            logger.error("  Available task IDs: %s", list(all_tasks))


def _log_public_methods(dynamic_flow: object) -> None:
    """Log the flow's public methods, and say loudly when it has no start method.

    Dunders are filtered out BEFORE ``getattr``: pydantic v2 exposes
    ``__signature__`` as a class-only descriptor on model instances, so
    ``getattr(instance, '__signature__')`` raises AttributeError. The ``and``
    short-circuits on the name check; the getattr default guards against any
    other raising descriptor.
    """
    flow_methods = [
        method
        for method in dir(dynamic_flow)
        if not method.startswith("_") and callable(getattr(dynamic_flow, method, None))
    ]
    logger.info("Flow has %d public methods: %s", len(flow_methods), flow_methods)

    start_methods = [m for m in flow_methods if m.startswith("starting_point_")]
    if start_methods:
        logger.info("✅ Found %d start methods: %s", len(start_methods), start_methods)
    else:
        logger.error("❌ NO START METHODS FOUND in created flow!")
        logger.error(
            "This is a critical error - flow cannot execute without start methods"
        )


def _log_flow_summary(flow_class: type) -> None:
    """Log what the created class holds, by method kind."""
    logger.info(_BANNER)
    logger.info("FLOW CREATION SUMMARY")
    logger.info(_BANNER)
    names = dir(flow_class)
    start_methods = [m for m in names if m.startswith("start_flow_")]
    listener_methods = [m for m in names if m.startswith("listen_task_")]
    router_methods = [
        m for m in names if m.startswith("router_") or m.startswith("route_")
    ]
    logger.info("✅ Created %d start methods: %s", len(start_methods), start_methods)
    logger.info(
        "✅ Created %d listener methods: %s", len(listener_methods), listener_methods
    )
    logger.info("✅ Created %d router methods: %s", len(router_methods), router_methods)
    logger.info(
        "Total flow methods: %d",
        len(start_methods) + len(listener_methods) + len(router_methods),
    )
    logger.info(_BANNER)
    logger.info("Flow configured successfully with proper flow structure")


class FlowBuilder:
    """
    Helper class for building CrewAI flows.
    """

    @staticmethod
    async def build_flow(
        flow_data: Dict[str, Any],
        repositories: Optional[Dict[str, Any]] = None,
        callbacks: Any = None,
        group_context: Any = None,
        restore_uuid: Optional[str] = None,
        resume_from_crew_sequence: Optional[int] = None,
        resume_from_execution_id: Optional[str] = None,
        user_token: Optional[str] = None,
        group_id: Optional[str] = None,
    ) -> Any:
        """
        Build a CrewAI flow from flow data.

        Args:
            flow_data: Flow data from the database
            repositories: Dictionary of repositories (optional)
            callbacks: Dictionary of callbacks (optional)
            group_context: Group context for multi-tenant isolation (optional)
            restore_uuid: UUID of a previous flow execution to resume from (optional)
            resume_from_crew_sequence: Sequence of the crew to RESUME AT (optional).
                Crews with sequence < this value are skipped and replaced by
                their checkpointed output; this crew and everything after it
                re-run. Note the strict <: passing a completed crew's own
                sequence RE-RUNS that crew rather than skipping it.
            resume_from_execution_id: Execution ID of checkpoint to resume from (optional).
                Used to query execution traces for previous crew outputs.
            user_token: User access token for OBO authentication (optional)
            group_id: Group ID for multi-tenant isolation (optional)

        Returns:
            CrewAIFlow: A configured CrewAI Flow instance
        """
        logger.info("Building the flow")
        _log_resume_request(resume_from_crew_sequence, resume_from_execution_id)

        if not flow_data:
            logger.error("No flow data provided")
            raise ValueError("No flow data provided")

        try:
            # Parse flow configuration
            flow_config = flow_data.get("flow_config", {})

            if not flow_config:
                logger.warning("No flow_config found in flow data")
                # Try to parse flow_config from a string if needed
                raw_config = flow_data.get("flow_config")
                if isinstance(raw_config, str):
                    try:
                        flow_config = json.loads(raw_config)
                        logger.info("Successfully parsed flow_config from string")
                    except json.JSONDecodeError as e:
                        logger.error(f"Failed to parse flow_config string: {e}")

            flow_keys = sorted(flow_config) if isinstance(flow_config, dict) else []
            logger.info(f"Flow configuration keys for processing: {flow_keys}")

            # Inject top-level edges and nodes into flow_config so that
            # downstream code (HITL gate detection, checkpoint checks) can find them.
            # The flow JSON stores edges/nodes at the top level, not inside flow_config.
            if "edges" not in flow_config and flow_data.get("edges"):
                flow_config["edges"] = flow_data["edges"]
            if "nodes" not in flow_config and flow_data.get("nodes"):
                flow_config["nodes"] = flow_data["nodes"]

            _enable_persistence_if_needed(flow_data, flow_config)

            # Check for starting points
            starting_points = flow_config.get("startingPoints", [])
            if not starting_points:
                logger.error("No starting points defined in flow configuration")
                raise ValueError("No starting points defined in flow configuration")

            # Check for listeners
            listeners = flow_config.get("listeners", [])
            logger.info(f"Found {len(listeners)} listeners in flow config")

            # Check for routers (conditional routing)
            routers = flow_config.get("routers", [])
            logger.info(f"Found {len(routers)} routers in flow config")

            # CRITICAL: Collect MCP requirements from tasks before creating agents
            # This follows the same pattern as regular crew execution in crew_preparation.py
            agent_mcp_requirements = (
                await FlowConfigManager.collect_agent_mcp_requirements(
                    flow_config, repositories, group_context
                )
            )
            logger.info(
                f"Collected MCP requirements for {len(agent_mcp_requirements)} agents from flow tasks"
            )

            # Parse all tasks, agents, and tools
            all_agents: Dict[str, Any] = {}
            all_tasks: Dict[str, Any] = {}

            # Process all starting points first to collect tasks and agents using FlowProcessorManager
            # Note: FlowProcessorManager returns method names, but we need the actual task objects
            # So we'll still populate all_tasks dict here
            starting_point_methods = await FlowProcessorManager.process_starting_points(
                flow_config, all_tasks, repositories, group_context, callbacks
            )
            logger.info(
                f"FlowProcessorManager returned {len(starting_point_methods)} starting point methods"
            )

            # Process all listener tasks using FlowProcessorManager
            listener_methods = await FlowProcessorManager.process_listeners(
                flow_config, all_tasks, repositories, group_context, callbacks
            )
            logger.info(
                f"FlowProcessorManager returned {len(listener_methods)} listener methods"
            )

            # Process router tasks using FlowProcessorManager
            router_configs = await FlowProcessorManager.process_routers(
                flow_config, all_tasks, repositories, group_context, callbacks
            )
            logger.info(
                f"FlowProcessorManager returned {len(router_configs)} router configs"
            )

            # Build all_agents from all_tasks
            for task_obj in all_tasks.values():
                if hasattr(task_obj, "agent") and task_obj.agent:
                    agent = task_obj.agent
                    if hasattr(agent, "role"):
                        all_agents[agent.role] = agent

            # Now build the flow class with proper structure
            # Create a dynamic flow class
            logger.info("=" * 100)
            logger.info("ABOUT TO CREATE DYNAMIC FLOW CLASS")
            logger.info("=" * 100)
            logger.info(f"Starting points count: {len(starting_points)}")
            logger.info(f"Listeners count: {len(listeners)}")
            logger.info(f"Routers count: {len(routers)}")
            logger.info(f"All agents count: {len(all_agents)}")
            logger.info(f"All tasks count: {len(all_tasks)}")

            # Log details of starting points
            logger.info(f"All tasks available: {list(all_tasks.keys())}")
            logger.info(f"Starting points structure: {starting_points}")

            _log_starting_task_ids(starting_points, all_tasks)

            # Outputs for the crews this resume skips: read from the written
            # checkpoint, falling back to the legacy trace reconstruction for
            # executions that predate it. See flow_builder/checkpoint_resume.py.
            from src.services.flow_builder.checkpoint_resume import (
                load_resume_outputs,
            )

            checkpoint_outputs, checkpoint_identities = await load_resume_outputs(
                resume_from_execution_id,
                repositories,
                from_unit=resume_from_crew_sequence,
                group_ids=(
                    getattr(group_context, "group_ids", None)
                    or ([group_id] if group_id else [])
                ),
            )

            # Pass the processed listener_methods (with crew grouping) instead of raw listeners
            dynamic_flow = await FlowBuilder._create_dynamic_flow(
                starting_point_methods,
                listener_methods,
                routers,
                all_agents,
                all_tasks,
                flow_config,
                callbacks,
                group_context,
                restore_uuid,
                resume_from_crew_sequence,
                checkpoint_outputs,
                user_token=user_token,
                group_id=group_id,
                checkpoint_identities=checkpoint_identities,
                resume_from_execution_id=resume_from_execution_id,
            )

            logger.info("=" * 100)
            logger.info(
                f"✅ Dynamic flow created successfully, type: {type(dynamic_flow)}"
            )
            logger.info("=" * 100)

            _log_public_methods(dynamic_flow)
            return dynamic_flow
        except Exception as e:
            logger.error(f"Error building flow: {e}", exc_info=True)
            raise ValueError(f"Failed to build flow: {str(e)}") from e

    @staticmethod
    async def _create_dynamic_flow(
        starting_points: List[Any],
        listener_crews: List[Any],
        routers: List[Any],
        all_agents: Dict[str, Any],
        all_tasks: Dict[str, Any],
        flow_config: Optional[Dict[str, Any]] = None,
        callbacks: Any = None,
        group_context: Any = None,
        restore_uuid: Optional[str] = None,
        resume_from_crew_sequence: Optional[int] = None,
        checkpoint_outputs: Optional[Dict[str, Any]] = None,
        user_token: Optional[str] = None,
        group_id: Optional[str] = None,
        checkpoint_identities: Optional[Dict[str, Any]] = None,
        resume_from_execution_id: Optional[str] = None,
    ) -> Any:
        """
        Create a dynamic flow class with all start, listener, and router methods.

        IMPORTANT: Creates ONE listener per crew, not per task. Tasks within a crew execute
        sequentially using task.context (set up by FlowProcessorManager.process_listeners).

        Args:
            starting_points: List of tuples (method_name, task_ids, task_objects, crew_name) for starting point crews
            listener_crews: List of tuples from process_listeners:
                (method_name, crew_id, task_ids, task_objects, crew_name, listen_to_task_ids, condition_type)
                Each tuple represents ONE listener crew (with sequential tasks inside)
            routers: List of original router configuration dictionaries from flow_config
            all_agents: Dictionary of configured agents
            all_tasks: Dictionary of configured tasks (with task.context dependencies set)
            flow_config: Flow configuration including state and persistence settings
            callbacks: Dictionary of callback handlers for execution logging
            group_context: Group context for multi-tenant isolation
            restore_uuid: UUID of a previous flow execution to resume from (optional)
            resume_from_crew_sequence: Sequence of the crew to RESUME AT (optional).
                Crews with sequence < this value are skipped and replaced by
                their checkpointed output; this crew and everything after it
                re-run. Note the strict <: passing a completed crew's own
                sequence RE-RUNS that crew rather than skipping it.
            checkpoint_outputs: Checkpoint outputs from previous execution (optional)
            user_token: User access token for OBO authentication (optional)
            group_id: Group ID for multi-tenant isolation (optional)

        Returns:
            CrewAIFlow: An instance of the dynamically created flow class
        """
        settings = flow_class_settings(flow_config)
        if settings.persistence_enabled:
            logger.info("Persistence enabled at level: %s", settings.persistence_level)
            if restore_uuid:
                logger.info("Flow will resume from checkpoint: %s", restore_uuid)

        # Crew sequence = position in the RUN order (topological over the listen
        # edges), never the config's listing order — see flow_builder/crew_sequence.py.
        # resume_from_crew_sequence names the crew TO RUN; lower ones are skipped.
        crew_sequences = sequences_by_method(starting_points, listener_crews)
        crew_sequence_counter = max(crew_sequences.values(), default=0)
        # Decided ONCE for the whole flow, before any crew is built: a crew's
        # verdict depends on crews that may be built after it (declaration
        # order is not dependency order), so it cannot be answered lazily.
        # Is this run continuing ITSELF (a gate approved, a pause released), or
        # resuming a checkpoint written by a DIFFERENT run? Only the second can
        # have been edited in between — see CrewSkipPolicy.decide.
        this_job_id = (
            (callbacks or {}).get("job_id") if isinstance(callbacks, dict) else None
        )
        same_execution = bool(
            resume_from_execution_id
            and this_job_id
            and str(resume_from_execution_id) == str(this_job_id)
        )
        skip_policy = CrewSkipPolicy.decide(
            resume_from_crew_sequence,
            checkpoint_identities,
            starting_points=starting_points,
            listener_crews=listener_crews,
            flow_config=flow_config,
            same_execution=same_execution,
        )
        if resume_from_crew_sequence is not None:
            logger.info(_BANNER)
            logger.info(
                "CHECKPOINT RESUME MODE - Will skip crews with sequence < %s "
                "(will run sequence %s and beyond)",
                resume_from_crew_sequence,
                resume_from_crew_sequence,
            )
            logger.info(_BANNER)

        # The factory and callback builder are read from THIS module, so the
        # builder stays the one place that decides what a flow is built with.
        assembly = FlowAssembly(
            factory=FlowMethodFactory,
            create_execution_callbacks=create_execution_callbacks,
            flow_config=flow_config,
            skip_policy=skip_policy,
            crew_sequences=crew_sequences,
            checkpoint_outputs=checkpoint_outputs,
            resume_from_crew_sequence=resume_from_crew_sequence,
            callbacks=callbacks,
            group_context=group_context,
            user_token=user_token,
            group_id=group_id,
            all_tasks=all_tasks,
            same_execution=same_execution,
        )
        assembly.members.update(
            base_class_members(
                settings, flow_config, assembly.method_crews, assembly.crew_identities
            )
        )
        add_starting_point_methods(assembly, starting_points)
        add_listener_methods(assembly, listener_crews, starting_points, routers)

        # HITL gate nodes pause the flow for human approval before continuing.
        declared_gates = config_records(flow_config, "hitlGates")
        gate_nodes = add_gate_node_methods(
            assembly, starting_points, listener_crews, crew_sequence_counter
        )
        logger.info("Processed %d HITL gate nodes", len(declared_gates) + gate_nodes)

        crew_to_method = build_crew_to_method(
            listener_crews,
            starting_points,
            config_records(flow_config, "startingPoints"),
            routers,
            all_tasks,
        )
        logger.info("Crew -> method map for routers: %s", crew_to_method)
        router_dependencies = add_router_methods(
            assembly,
            routers,
            crew_to_method,
            default_method=default_start_method(starting_points),
            sequence=crew_sequence_counter,
        )
        class_methods = assembly.members

        # Gate resume points follow completed crews, regardless of router declaration order.
        crew_methods = {entry[0] for entry in starting_points + listener_crews}
        crew_methods.update(crew_to_method.values())
        for name in crew_methods:
            if name in class_methods:
                class_methods[name] = track_completion(class_methods[name], name)
        validate_router_upstreams(router_dependencies, class_methods)

        # CRITICAL: Create the DynamicFlow class WITH all methods using type()
        # This allows the FlowMeta metaclass to process @start() and @listen() decorators
        logger.info(_BANNER)
        logger.info("CREATING DYNAMICFLOW CLASS with %d methods", len(class_methods))
        logger.info("  persistence_enabled: %s", settings.persistence_enabled)
        logger.info("  restore_uuid: %s", restore_uuid)
        logger.info(_BANNER)

        DynamicFlow = type(
            "DynamicFlow",  # Class name
            (CrewAIFlow,),  # Base classes (includes FlowMeta metaclass)
            class_methods,  # All methods in dictionary
        )
        logger.info("✅ DynamicFlow class created with FlowMeta metaclass processing")

        # Checkpoint/resume: the flow's state is saved after every method.
        if settings.persistence_enabled:
            DynamicFlow = with_persistence(DynamicFlow, group_id)

        # State restoration happens at kickoff, when 'id' is passed in inputs
        # (BackendFlow.kickoff passes inputs={"id": restore_uuid}, built by
        # flow_run_inputs.kickoff_inputs); the persistence loads the state for
        # that id.
        if restore_uuid and settings.persistence_enabled:
            logger.info(
                "Flow will resume from checkpoint %s when kickoff is called with id "
                "in inputs",
                restore_uuid,
            )
        flow_instance = DynamicFlow()
        _log_flow_summary(DynamicFlow)
        return flow_instance
