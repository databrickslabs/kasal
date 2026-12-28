"""
Flow methods module for CrewAI flow execution.

This module handles dynamic creation of flow methods (starting points, listeners, routers).
"""

from typing import Any, Callable, Dict, List, Optional

from src.core.logger import LoggerManager
from src.services.execution.harnesses import active_harness
from src.services.execution.run_timeout import flow_crew_kickoff_timeout
from src.services.flow_builder.modules.flow_chain_inputs import (
    chain_outputs,
    inject_chain_outputs,
    injection_source,
    previous_output_context,
    store_previous_outputs,
)
from src.services.flow_builder.modules.flow_crew_run import (
    agents_by_role,
    build_flow_crew,
    capture_cicd_artifact,
    crew_kwargs_for,
    flow_state,
    kickoff_flow_crew,
    log_agents_without_tools,
    log_task_dependencies,
    prepare_crew_run,
    store_crew_output,
)
from src.services.flow_builder.modules.flow_hitl_gate import create_hitl_gate_method
from src.services.flow_builder.modules.skipped_crew_output import (
    restored_output,
    store_restored_output,
)
from src.services.flow_builder.modules.task_context import (
    task_with_context,
    tasks_for_review,
)
from src.services.flow_builder.runtime import listen, start

from .flow_conditions import state_snapshot

# Initialize logger - use flow logger for flow execution
logger = LoggerManager.get_instance().flow


def extract_final_answer(results: Any) -> str:
    """
    Extract only the final answer from flow results, excluding the thinking process.

    CrewAI agent outputs often include the full thinking process followed by "Final Answer:".
    This function extracts only the final answer portion for cleaner context passing between
    crews in a flow.

    Args:
        results: Flow results which can be:
            - List of dicts with 'content' key
            - CrewOutput/TaskOutput object with 'raw' attribute
            - String
            - Other iterable

    Returns:
        str: The extracted final answer, or the full content if no "Final Answer:" marker found
    """
    if not results:
        return ""

    # Get the first result
    first_result = results[0] if hasattr(results, "__getitem__") else results

    # Handle list of dicts with 'content' key
    if isinstance(first_result, list):
        # Multiple content items - extract final answer from each and join
        contents = []
        for item in first_result:
            if isinstance(item, dict) and "content" in item:
                content: str = item["content"]
                # Extract only the Final Answer portion if present
                if "Final Answer:" in content:
                    # Get everything after "Final Answer:"
                    final_answer_part = content.split("Final Answer:")[-1].strip()
                    contents.append(final_answer_part)
                elif "Final Answer" in content:
                    # Handle case without colon
                    final_answer_part = content.split("Final Answer")[-1].strip()
                    # Remove leading colon or newline if present
                    final_answer_part = final_answer_part.lstrip(":").strip()
                    contents.append(final_answer_part)
                else:
                    contents.append(content)
            elif isinstance(item, str):
                contents.append(item)
        return "\n\n".join(contents)

    # Handle dict with 'content' key
    if isinstance(first_result, dict) and "content" in first_result:
        content = first_result["content"]
    # Handle objects with 'raw' attribute (TaskOutput, CrewOutput)
    elif hasattr(first_result, "raw") and first_result.raw:
        content = str(first_result.raw)
    # Handle string
    elif isinstance(first_result, str):
        content = first_result
    else:
        # Fallback to string conversion
        content = str(first_result)

    # Extract only the Final Answer portion if present
    if "Final Answer:" in content:
        return content.split("Final Answer:")[-1].strip()
    elif "Final Answer" in content:
        final_answer_part = content.split("Final Answer")[-1].strip()
        return final_answer_part.lstrip(":").strip()

    return content


async def get_model_context_limits(agent: Any, group_context: Any) -> tuple[int, int]:
    """
    Get the context window and max output tokens for the agent's model using ModelConfigService.

    Args:
        agent: CrewAI Agent instance with llm attribute
        group_context: Group context for multi-tenant isolation

    Returns:
        tuple[int, int]: (context_window_tokens, max_output_tokens), defaults to (128000, 16000) if not found
    """
    default_context_window = 128000
    default_max_output = 16000

    try:
        # Get the model name from agent's llm attribute
        model_name = None
        if hasattr(agent, "llm") and agent.llm:
            # The agent.llm could be a LiteLLM instance or string
            if isinstance(agent.llm, str):
                model_name = agent.llm
            elif hasattr(agent.llm, "model"):
                model_name = agent.llm.model
            else:
                logger.warning(f"Agent LLM has unknown type: {type(agent.llm)}")
                return default_context_window, default_max_output

        if not model_name:
            logger.info("No model name found for agent, using defaults")
            return default_context_window, default_max_output

        # Extract group_id from group_context
        group_id = None
        if group_context:
            if hasattr(group_context, "primary_group_id"):
                group_id = group_context.primary_group_id
            elif hasattr(group_context, "group_ids") and group_context.group_ids:
                group_id = group_context.group_ids[0]

        if not group_id:
            logger.info("No group_id found, using defaults")
            return default_context_window, default_max_output

        # Use ModelConfigService to get model configuration
        from src.db.session import routed_scoped_session
        from src.services.settings.models import ModelConfigService

        async with routed_scoped_session() as session:
            model_config_service = ModelConfigService(session, group_id)
            model_config = await model_config_service.find_by_key(model_name)

            if model_config:
                context_window = (
                    model_config.context_window
                    if hasattr(model_config, "context_window")
                    and model_config.context_window
                    else default_context_window
                )
                max_output = (
                    model_config.max_output_tokens
                    if hasattr(model_config, "max_output_tokens")
                    and model_config.max_output_tokens
                    else default_max_output
                )

                logger.info(
                    f"Model {model_name}: context_window={context_window}, max_output_tokens={max_output}"
                )
                return context_window, max_output

            logger.info(f"No model config found for {model_name}, using defaults")
            return default_context_window, default_max_output

    except Exception as e:
        logger.warning(f"Error getting model config: {e}, using defaults")
        return default_context_window, default_max_output


async def configure_flow_crew_memory(
    crew_kwargs: Dict[str, Any],
    agents: List[Any],
    task_list: List[Any],
    crew_name: str,
    group_id: Optional[str],
    user_token: Optional[str],
) -> Dict[str, Any]:
    """Wire the unified Databricks/Lakebase memory backend into a flow crew.

    Crews built inside a Flow never went through ``CrewMemoryService`` like the
    regular crew path (crew_preparation step 8), so they fell back to CrewAI's
    default LanceDB + OpenAI embedder and failed with
    ``CHROMA_OPENAI_API_KEY is not set``. This mirrors the crew-mode setup:
    fetch the backend config, build the Databricks embedder, create the unified
    storage, and attach the configured ``Memory`` to the crew + its agents.
    Falls back gracefully (CrewAI default) when no backend is configured.
    """
    from src.schemas.memory_backend import MemoryBackendConfig as MemBackConfig
    from src.services.execution.config.embedder_config_builder import (
        EmbedderConfigBuilder,
    )
    from src.services.memory.run.crew_memory import CrewMemoryService

    model = None
    if agents and getattr(agents[0], "llm", None) is not None:
        model = getattr(agents[0].llm, "model", None)

    mem_service_config = {
        "group_id": group_id,
        "agents": [{"role": getattr(a, "role", "")} for a in agents],
        "tasks": [
            {"description": getattr(t, "description", "") or getattr(t, "name", "")}
            for t in task_list
        ],
        "name": crew_name,
        "model": model,
    }
    memory_service = CrewMemoryService(mem_service_config, user_token=user_token)

    try:
        memory_backend_config = await memory_service.fetch_memory_backend_config()
    except Exception as e:  # pragma: no cover - defensive
        logger.warning(f"[FLOW MEMORY] Could not fetch memory backend config: {e}")
        memory_backend_config = None

    # Build the embedder (callable for databricks/lakebase, provider dict otherwise).
    custom_embedder = None
    try:
        embedder_build_config = {
            "agents": [{"embedder_config": None}],
            "group_id": group_id,
        }
        embedder_builder = EmbedderConfigBuilder(embedder_build_config, user_token)
        crew_kwargs, custom_embedder, _ = await embedder_builder.configure_embedder(
            crew_kwargs
        )
    except Exception as e:
        logger.warning(f"[FLOW MEMORY] Embedder configuration failed: {e}")

    if not memory_backend_config:
        # Mirror the crew path (crew_preparation step 8): when no ACTIVE backend
        # config exists (e.g. the "Disabled Configuration" row → get_active_config
        # returns None), fall back to the DEFAULT local backend and STILL run the
        # memory wiring below — so the Databricks embedder is attached to the crew
        # + agents. Returning here would leave crew_kwargs["memory"]=True, so
        # CrewAI builds its OWN default Memory (ChromaDB + OpenAI embedder) and the
        # save_to_memory / search_memory tools fail with
        # "CHROMA_OPENAI_API_KEY is not set". (If no embedder can be built,
        # configure_crew_memory_components disables memory gracefully.)
        memory_backend_config = {"backend_type": "default"}

    try:
        crew_id = memory_service.generate_crew_id()
        # Align flow memory with the crew path: point CREWAI_STORAGE_DIR at the
        # deterministic local store so flow DEFAULT memory writes/reads the same
        # place crews do (the known KASAL_MEMORY_DIR root), not CrewAI's default
        # location. Crews do this in crew_preparation right after generate_crew_id.
        memory_service.setup_storage_directory(crew_id, memory_backend_config)
        backend_type = memory_backend_config.get("backend_type")
        embedder_for_backend = (
            custom_embedder
            if backend_type in ("databricks", "lakebase")
            else crew_kwargs.get("embedder")
        )
        unified_storage = await memory_service.create_unified_storage(
            memory_backend_config, crew_id, embedder_for_backend
        )
        memory_config = MemBackConfig(**memory_backend_config)
        # Resolve the optional memory-analysis LLM override into a configured
        # instance so CrewAI Memory doesn't fall back to OpenAI and 401.
        memory_llm_override = await memory_service.resolve_memory_llm_override(
            memory_config
        )
        crew_kwargs = memory_service.configure_crew_memory_components(
            crew_kwargs,
            memory_config,
            unified_storage,
            crew_id,
            custom_embedder,
            memory_llm_override=memory_llm_override,
        )
        # Register for end-of-run maintenance. A flow builds a Memory per crew
        # here, deep inside the flow's wiring, and the subprocess teardown that
        # drains the write pool has no reference to any of them — so without
        # this a flow-only workspace would never consolidate its memory.
        try:
            from src.services.memory.maintenance.passes import (
                register_memory_for_maintenance,
            )

            register_memory_for_maintenance(crew_kwargs.get("memory"))
        except Exception as reg_err:  # noqa: BLE001 — maintenance is best-effort
            logger.debug(f"[FLOW MEMORY] Maintenance registration skipped: {reg_err}")
        logger.info(
            f"[FLOW MEMORY] Configured unified memory (backend={backend_type}, crew_id={crew_id})"
        )
    except Exception as e:
        logger.warning(f"[FLOW MEMORY] Failed to configure unified memory backend: {e}")
        # Disable memory rather than leave crew_kwargs["memory"]=True — a bare
        # True makes CrewAI build its own ChromaDB+OpenAI Memory and fail with
        # "CHROMA_OPENAI_API_KEY is not set". Graceful degradation = no memory.
        crew_kwargs["memory"] = False

    return crew_kwargs


def _dedupe_flow_agent_task_tools(agents: List[Any], task_list: List[Any]) -> None:
    """Strip an agent's tool when the SAME tool (by name) is on a task it runs.

    Flow crews are assembled from already-built CrewAI ``Agent``/``Task`` objects,
    so we de-dupe on the instantiated tools' ``.name`` rather than config ids.
    For each task with an assigned agent, any agent tool whose name also appears
    among the task's tools is removed from the agent — the task-level instance is
    the configured, authoritative one. Best-effort: never raises (a flow must run
    even if this normalization can't be applied).

    BEHAVIOR-PRESERVING GUARD: CrewAI lets a tool-less task inherit its agent's
    tools. So an agent that also runs a task with NO tools is skipped entirely —
    stripping its tools would strand that inheriting task. Identical tool set to
    before for every crew except the exact duplicate case being fixed.
    """
    try:
        # Agents (by identity) that have at least one tool-less task → skip them.
        agents_with_inheriting_task = set()
        for task in task_list:
            agent = getattr(task, "agent", None)
            if agent is None:
                continue
            if not (getattr(task, "tools", None) or []):
                agents_with_inheriting_task.add(id(agent))

        for task in task_list:
            agent = getattr(task, "agent", None)
            if agent is None:
                continue
            if id(agent) in agents_with_inheriting_task:
                continue
            task_tools = getattr(task, "tools", None) or []
            agent_tools = getattr(agent, "tools", None) or []
            if not task_tools or not agent_tools:
                continue
            task_tool_names = {
                getattr(t, "name", None) for t in task_tools if getattr(t, "name", None)
            }
            if not task_tool_names:
                continue
            kept = [
                t
                for t in agent_tools
                if getattr(t, "name", None) not in task_tool_names
            ]
            if len(kept) != len(agent_tools):
                removed = [
                    getattr(t, "name", "?")
                    for t in agent_tools
                    if getattr(t, "name", None) in task_tool_names
                ]
                agent.tools = kept
                agent_role = getattr(agent, "role", "Unknown")
                logger.info(
                    f"[FLOW] Agent '{agent_role}': removed tool(s) {removed} also "
                    f"present on its task — built at task level with the task's "
                    f"config (avoids an empty-config duplicate tool instance)."
                )
    except Exception as e:  # noqa: BLE001 — normalization must never break a flow
        logger.debug(f"[FLOW] agent∩task tool de-dupe skipped: {e}")


def crew_inputs_from_state(flow: Any) -> Dict[str, Any]:
    """The flow's state, as inputs for a crew it is about to run.

    The missing link between a flow receiving a value and that value MEANING
    anything. A flow merges its inputs into state, but a crew interpolates
    `{placeholders}` from the inputs passed to ITS kickoff — and both crew call
    sites passed none. Observed on a real run: `topic="swiss news"` reached flow
    state correctly, and the crew then executed a task that still read
    "related to a specified {topic}" literally, searched for whatever its memory
    suggested, and returned a raw tool payload.

    ``id`` is dropped: it is the checkpoint handle, not something a task should
    ever interpolate.

    Best-effort — a flow with no state, or a state that is not a mapping, simply
    passes nothing, exactly as before.
    """
    # `state_snapshot` takes the UNION of model_dump, __pydantic_extra__ and
    # vars() rather than the first that works, and that difference is load
    # bearing. Pydantic only routes an undeclared name into __pydantic_extra__
    # when `getattr` RAISES; `items` is a live method on DictLikeState, so
    # `state["items"] = [...]` — what merge_parsed_json writes whenever a crew
    # emits a top-level JSON array — lands in plain __dict__ and model_dump
    # never sees it. A crew interpolating `{items}` then got nothing.
    return {
        key: value
        for key, value in state_snapshot(getattr(flow, "state", None)).items()
        if key != "id"  # the checkpoint handle, never something a task reads
    }


def attach_memory_seams(crew: Any, crew_label: str, request: str | None = None) -> None:
    """Wire runtime recall + per-task persistence onto an already-built crew.

    MUST be called for every flow crew that has memory configured. The engine
    carries ``Crew.memory`` but its execution loop never consults it (see
    ``memory/memory_hooks.py``): recall happens through ``crew.context_providers``
    and persistence through ``crew.output_sinks``. A crew built with
    ``memory=True`` and a fully configured backend but without these seams is
    silently memory-less — it neither reads nor writes, with no error to show it.

    Best-effort by design: a broken memory backend must never break a flow.
    """
    try:
        from src.services.memory.run.persist import make_memory_output_sink
        from src.services.memory.run.recall import make_memory_context_provider

        # Through the binding — see crew_preparation for why.
        engine = active_harness()
        crew_memory = engine.crew_memory(crew)
        # ``request`` leads the recall query so a saved crew does not match its
        # own history on template text alone. Always None here today: a flow
        # cannot receive inputs at all yet (kickoff_async takes none), so there
        # is nothing carrying the run's request. Wire it when that lands.
        memory_provider = make_memory_context_provider(crew_memory, request)
        memory_sink = make_memory_output_sink(crew_memory)
        engine.wire_memory(crew, provider=memory_provider, sink=memory_sink)
        if memory_provider is not None or memory_sink is not None:
            logger.info(
                f"Memory recall provider + persist sink attached to {crew_label}"
            )
        else:
            logger.info(
                f"No usable memory instance on {crew_label} — recall/persist not attached"
            )
    except Exception as mem_err:
        logger.warning(f"Flow crew memory wiring skipped (non-fatal): {mem_err}")


def collect_task_agents(task_list: List[Any]) -> List[Any]:
    """Unique agents assigned to ``task_list``, in first-seen task order.

    Deliberately not ``list(set(t.agent for t in task_list))``: the engine's
    ``Agent`` is a non-frozen Pydantic model, so Pydantic sets ``__hash__ = None``
    and ``set()`` raises ``TypeError: unhashable type: 'Agent'`` — every flow with
    a listener or router died there. Identity de-dupe via ``id()`` matches
    ``_dedupe_flow_agent_task_tools`` above, and preserving task order makes the
    derived crew name (``agents[0].role``) deterministic rather than dependent on
    set iteration order. Tasks with no agent are skipped instead of contributing a
    ``None`` to the crew's agent list.
    """
    agents: List[Any] = []
    seen = set()
    for task in task_list:
        agent = getattr(task, "agent", None)
        if agent is None or id(agent) in seen:
            continue
        seen.add(id(agent))
        agents.append(agent)
    return agents


def _emit_checkpoint_restored(crew_name: str, output: Any) -> None:
    """Put a restored crew on the trace, marked as restored.

    A skipped crew used to emit nothing, so a resumed run's timeline showed
    only the part that re-ran and read as a partial job. This gives it a row
    of its own — ``crew_checkpoint_restored`` — rather than a synthetic
    completion event, so the trace shows the whole flow WITHOUT claiming the
    crew executed.

    Fail-open: a trace row is never worth failing a run for.
    """
    try:
        from src.core.events import event_bus
        from src.core.events.types import CrewCheckpointRestoredEvent

        event_bus.emit(
            None,
            CrewCheckpointRestoredEvent(crew_name=crew_name, output=output),
        )
    except Exception as e:  # noqa: BLE001
        logger.warning(
            f"Could not emit checkpoint-restored event for '{crew_name}' "
            f"(non-fatal): {e}"
        )


def _crew_identity(crew_name: Optional[str], task_list: Any) -> Optional[str]:
    """The content hash of the crew about to run, or None if it cannot be taken.

    The SAME identity the resume path uses, computed from the same runtime
    objects — so "has this crew changed" cannot be answered two different ways
    depending on which feature is asking.
    """
    try:
        from src.services.flow_builder.checkpoint_identity import (
            compute_crew_identity,
        )

        return compute_crew_identity(crew_name, task_list or [])
    except Exception as exc:  # noqa: BLE001 — identity is a guard, not a gate
        logger.debug(f"[flow-reuse] could not compute crew identity: {exc}")
        return None


def _reuse_check(flow: Any, crew_name: Optional[str], task_list: Any) -> Optional[Any]:
    """A previous turn's answer for this crew, when reusing it is safe.

    None means run. Every doubtful case returns None — see `flow_reuse`.
    """
    if not crew_name:
        return None
    try:
        from src.services.flow_builder.conversation.reuse import (
            crews_that_answer,
            emit_reused,
            reusable_output,
            reuse_enabled,
        )

        config = getattr(flow, "_kasal_flow_config", None) or {}
        state_config = config.get("state") if isinstance(config, dict) else None
        refresh = (
            bool(config.get("refresh_outputs")) if isinstance(config, dict) else False
        )
        if not reuse_enabled(state_config, refresh):
            return None

        # Prefer the hash taken when the flow was compiled: it is the one the
        # outcome registry carries, so "has this crew changed" is answered the
        # same way wherever it is asked.
        identity = (getattr(flow, "_kasal_crew_identities", {}) or {}).get(
            crew_name
        ) or _crew_identity(crew_name, task_list)
        state = getattr(flow, "state", None)
        output = reusable_output(
            state,
            crew_name,
            identity,
            # Terminal crews AND the one this turn selected. Passing only the
            # terminal set let narrowing choose a crew and reuse skip it, so the
            # turn ran nothing and the chat got no answer.
            crews_that_answer(config, flow),
            refresh,
        )
        if output is None:
            return None
        logger.info(
            f"♻️  Reusing '{crew_name}' output from an earlier turn — not running it again"
        )
        emit_reused(crew_name, output)
        return output
    except Exception as exc:  # noqa: BLE001 — never block a run over reuse
        logger.debug(f"[flow-reuse] check failed, running the crew: {exc}")
        return None


def _store_output_slug(flow: Any, crew_name: Optional[str], result: Any) -> None:
    """Store a crew's output under an interpolatable name as well."""
    try:
        from src.services.flow_builder.conversation.reuse import output_slug

        slug = output_slug(crew_name or "")
        if slug and slug != crew_name:
            flow.state[slug] = result
    except Exception as exc:  # noqa: BLE001
        logger.debug(f"[flow-reuse] could not store output slug: {exc}")


def _record_crew_identity(flow: Any, crew_name: Optional[str], task_list: Any) -> None:
    """Stamp which crew produced the output just written into state."""
    if not crew_name:
        return
    try:
        from src.services.flow_builder.conversation.reuse import record_identity

        record_identity(
            getattr(flow, "state", None),
            crew_name,
            _crew_identity(crew_name, task_list),
        )
    except Exception as exc:  # noqa: BLE001
        logger.debug(f"[flow-reuse] could not record identity: {exc}")


class FlowMethodFactory:
    """
    Factory for creating dynamic flow methods (starting points, listeners, routers).
    """

    @staticmethod
    def create_starting_point_crew_method(
        method_name: str,
        task_list: List[Any],
        crew_name: str,
        callbacks: Optional[Dict[str, Any]],
        group_context: Optional[Any],
        create_execution_callbacks: Callable,
        crew_data: Optional[Any] = None,
        user_token: Optional[str] = None,
        group_id: Optional[str] = None,
    ) -> Any:  # a runtime-tagged flow method (see runtime.flow.start/listen)
        """
        Create a starting point method that executes multiple tasks as a crew.

        Args:
            method_name: Name of the method
            task_list: List of Task objects to execute sequentially (with task.context dependencies set)
            crew_name: Name of the crew
            callbacks: Callbacks dict with job_id
            group_context: Group context for multi-tenant isolation
            create_execution_callbacks: Function to create execution callbacks
            crew_data: Crew data from database for configuration inheritance
            user_token: User access token for OBO authentication (optional)
            group_id: Group ID for multi-tenant isolation (optional)

        Returns:
            Async function decorated with @start()
        """

        task_list = tasks_for_review(task_list, method_name, callbacks)

        @start()
        async def starting_point_crew_method(self: Any) -> Any:
            """Starting point method - executes crew with multiple sequential tasks."""
            # Already answered on an earlier turn? A conversational flow
            # restores its state before every turn, so the crews upstream of the
            # one answering THIS question already have their results in memory.
            # Running them again spends minutes reproducing what is sitting
            # right there. `_reuse_check` decides — terminal crews, edited crews
            # and refreshes all fall through and run.
            reused = _reuse_check(self, crew_name, task_list)
            if reused is not None:
                return reused

            logger.info("=" * 80)
            logger.info("START CREW METHOD CALLED - Crew: %s", crew_name)
            logger.info("Number of tasks: %d", len(task_list))
            logger.info("=" * 80)

            agents = agents_by_role(task_list)
            log_agents_without_tools(agents)
            # De-dupe agent∩task tools (flow path): a tool present on BOTH an
            # agent and a task it runs is built twice — the agent copy carries the
            # agent-level config (often empty) and the task copy carries the task's
            # config. CrewAI then shows the LLM two same-named tools and it may pick
            # the empty one → e.g. "workspace_id ... required". The crew path fixes
            # this in CrewPreparation, but flow crews bypass that, so apply the
            # same normalization here on the built Agent/Task objects (match by
            # tool .name; the task instance is authoritative, so strip the agent's).
            _dedupe_flow_agent_task_tools(agents, task_list)
            logger.info(
                "Total unique agents: %d, tasks: %d", len(agents), len(task_list)
            )
            log_task_dependencies(task_list)

            harness = active_harness()
            crew_kwargs = crew_kwargs_for(
                harness,
                name=crew_name,
                agents=agents,
                tasks=task_list,
                crew_data=crew_data,
                crew_label="crew",
            )
            # The unified memory backend (Databricks/Lakebase), as on the crew
            # path. Without it the crew falls back to CrewAI's default LanceDB +
            # OpenAI embedder and fails with "CHROMA_OPENAI_API_KEY is not set".
            if crew_kwargs["memory"]:
                crew_kwargs = await configure_flow_crew_memory(
                    crew_kwargs, agents, task_list, crew_name, group_id, user_token
                )
            crew = build_flow_crew(harness, crew_kwargs)
            # Memory seams, as on the crew path: recall through a context
            # provider, per-task persistence through an output sink. The flow
            # subprocess flushes pending writes at flow end.
            attach_memory_seams(crew, f"flow crew '{crew_name}'")
            prepare_crew_run(
                crew,
                crew_kwargs,
                context=f"flow crew '{crew_name}'",
                callbacks=callbacks,
                create_execution_callbacks=create_execution_callbacks,
                group_context=group_context,
                group_id=group_id,
            )

            # Flow state IS the crew's inputs — this is what interpolates
            # {placeholders} in the crew's tasks. Passing nothing is why a
            # flow given `topic` ran a task that still said "{topic}".
            crew_inputs = crew_inputs_from_state(self)
            if crew_inputs:
                logger.info(
                    "Passing %s from flow state into crew '%s'",
                    sorted(crew_inputs),
                    crew_name,
                )
            result = await kickoff_flow_crew(
                crew,
                crew_inputs,
                agents,
                crew_label=f"Crew '{crew_name}'",
                timeout_message=(
                    f"Crew '{crew_name}' execution timed out after "
                    f"{flow_crew_kickoff_timeout() / 60:.0f} minutes"
                ),
            )

            state = flow_state(self)
            if result is not None and state is not None:
                store_crew_output(state, result, method_name, crew_name)
                # Also under a name a task can interpolate: the display name
                # has spaces, so `{agentic ai frameworks}` is not a placeholder
                # and a later crew had no way to ASK for what an earlier one
                # produced.
                _store_output_slug(self, crew_name, result)
                # Stamp WHICH crew produced it: an edited crew must not have its
                # old answer replayed on a later turn.
                _record_crew_identity(self, crew_name, task_list)
                capture_cicd_artifact(state, crew_name, result)
            return result

        # Set metadata on both wrapper AND wrapped function
        # CRITICAL: Must also set _meth.__name__ because StartMethod.__get__ creates a new
        # bound wrapper from _meth, which inherits __name__ from _meth (not the outer wrapper).
        # Without this, Flow.__init__ stores the method under the wrong name in _methods,
        # causing KeyError when kickoff_async tries to find it by the name in _start_methods.
        starting_point_crew_method.__name__ = method_name
        starting_point_crew_method.__qualname__ = method_name
        starting_point_crew_method._meth.__name__ = method_name
        starting_point_crew_method._meth.__qualname__ = method_name

        return starting_point_crew_method

    @staticmethod
    def create_listener_method(
        method_name: str,
        listener_tasks: List[Any],
        method_condition: Any,
        condition_type: str,
        callbacks: Optional[Dict[str, Any]],
        group_context: Optional[Any],
        create_execution_callbacks: Callable,
        crew_name: Optional[str] = None,
        crew_data: Optional[Any] = None,
        user_token: Optional[str] = None,
        group_id: Optional[str] = None,
    ) -> Any:  # a runtime-tagged flow method (see runtime.flow.start/listen)
        """
        Create a listener method for the flow.

        Args:
            method_name: Name of the method
            listener_tasks: List of task objects to execute
            method_condition: Condition for @listen() decorator (method name, and_(), or or_())
            condition_type: Type of condition (NONE, AND, OR)
            callbacks: Callbacks dict with job_id
            group_context: Group context for multi-tenant isolation
            create_execution_callbacks: Function to create execution callbacks
            crew_name: Name of the crew from flow configuration (for trace tracking)
            crew_data: Crew data from database containing memory and configuration settings
            user_token: User access token for OBO authentication (optional)
            group_id: Group ID for multi-tenant isolation (optional)

        Returns:
            Async function decorated with @listen()
        """
        decorator = listen(method_condition)

        listener_tasks = tasks_for_review(listener_tasks, method_name, callbacks)

        @decorator
        async def listener_method(self: Any, *results: Any) -> Any:
            """Listener method - executes when listening to a specific event."""
            # Already answered on an earlier turn? A conversational flow
            # restores its state before every turn, so the crews upstream of the
            # one answering THIS question already have their results in memory.
            # Running them again spends minutes reproducing what is sitting
            # right there. `_reuse_check` decides — terminal crews, edited crews
            # and refreshes all fall through and run.
            reused = _reuse_check(self, crew_name, listener_tasks)
            if reused is not None:
                return reused

            logger.info("=" * 80)
            logger.info(
                "LISTENER METHOD CALLED - Executing %slistener with %d tasks",
                (
                    f"{condition_type} conditional "
                    if condition_type in ["AND", "OR"]
                    else ""
                ),
                len(listener_tasks),
            )
            store_previous_outputs(self, results)
            logger.info("=" * 80)

            # Runtime tasks with the previous output in their descriptions,
            # cloned so review policies, tools, schemas and the private
            # identity checkpoints use are kept.
            previous_output = extract_final_answer(results) if results else None
            context = previous_output_context(previous_output)
            runtime_tasks = []
            for task in listener_tasks:
                runtime_tasks.append(task_with_context(task, context))
                logger.info(
                    "Created runtime task with injected context for agent: %s "
                    "(tools=%d, output_pydantic=%s)",
                    task.agent.role,
                    len(getattr(task, "tools", None) or []),
                    "yes" if getattr(task, "output_pydantic", None) else "no",
                )

            agents = collect_task_agents(runtime_tasks)
            log_agents_without_tools(agents)
            # The crew name from the flow config, else the first agent's role.
            listener_crew_name = crew_name or (
                agents[0].role
                if agents and getattr(agents[0], "role", None)
                else "Listener Crew"
            )
            logger.info(
                "Creating listener crew '%s' with %d agents and %d tasks",
                listener_crew_name,
                len(agents),
                len(runtime_tasks),
            )

            harness = active_harness()
            crew_kwargs = crew_kwargs_for(
                harness,
                name=listener_crew_name,
                agents=agents,
                tasks=runtime_tasks,
                crew_data=crew_data,
                crew_label="listener crew",
            )
            # The unified memory backend, as on the crew path (avoids the
            # CrewAI default LanceDB + OpenAI embedder / CHROMA_OPENAI_API_KEY).
            if crew_kwargs["memory"]:
                crew_kwargs = await configure_flow_crew_memory(
                    crew_kwargs,
                    agents,
                    runtime_tasks,
                    listener_crew_name,
                    group_id,
                    user_token,
                )
            crew = build_flow_crew(harness, crew_kwargs)
            # Memory seams — REQUIRED, same as starting-point crews. Listener
            # crews were configuring a memory backend and then never attaching
            # these hooks, so every @listen step ran with no recall and no
            # persistence despite reporting memory=True.
            attach_memory_seams(crew, f"flow listener crew '{listener_crew_name}'")
            prepare_crew_run(
                crew,
                crew_kwargs,
                context=f"flow listener crew '{listener_crew_name}'",
                callbacks=callbacks,
                create_execution_callbacks=create_execution_callbacks,
                group_context=group_context,
                group_id=group_id,
            )

            # The previous crews' payloads into the tools' _default_config.
            outputs, sources = chain_outputs(
                self, injection_source(self, previous_output)
            )
            inject_chain_outputs(agents, outputs, sources)

            # The SECOND crew call site (listener crews): the flow state is
            # what interpolates the crew's {placeholders}.
            result = await kickoff_flow_crew(
                crew,
                crew_inputs_from_state(self),
                agents,
                crew_label="Listener crew",
                timeout_message="Listener crew execution timed out",
            )

            state = flow_state(self)
            if result is not None and state is not None:
                store_crew_output(state, result, method_name, crew_name)
                # Also under a name a task can interpolate (see above), and
                # stamp which crew produced it.
                _store_output_slug(self, crew_name, result)
                _record_crew_identity(self, crew_name, listener_tasks)
            return result

        # Set metadata on both wrapper AND wrapped function
        # CRITICAL: Must also set _meth.__name__ because ListenMethod.__get__ creates a new
        # bound wrapper from _meth, which inherits __name__ from _meth (not the outer wrapper).
        listener_method.__name__ = method_name
        listener_method.__qualname__ = method_name
        listener_method._meth.__name__ = method_name
        listener_method._meth.__qualname__ = method_name

        return listener_method

    @staticmethod
    def create_skipped_crew_method(
        method_name: str,
        crew_name: str,
        crew_sequence: int,
        is_starting_point: bool = True,
        method_condition: Any = None,
        condition_type: str = "NONE",
        checkpoint_output: Any = None,
    ) -> Any:  # a runtime-tagged flow method (see runtime.flow.start/listen)
        """
        Create a stub method for a crew that should be skipped during checkpoint resume.

        When resuming from a checkpoint, crews that have already completed (sequence < resume_from)
        are replaced with stub methods that return the checkpoint output from the database,
        allowing the flow to continue with proper context for downstream crews.
        Note: resume_from is the sequence of the crew TO RUN, not the last completed.

        Args:
            method_name: Name of the flow method
            crew_name: Name of the crew being skipped
            crew_sequence: The sequence number of this crew
            is_starting_point: True if this is a starting point method, False for listener
            method_condition: For listeners, the method(s) to listen to
            condition_type: For listeners, the condition type (AND, OR, NONE)
            checkpoint_output: The actual output from the previous execution (from database traces)

        Returns:
            A decorated async method that returns the checkpoint output
        """
        logger.info(
            "Creating SKIP method '%s' for crew '%s' (sequence: %s)",
            method_name,
            crew_name,
            crew_sequence,
        )
        if checkpoint_output is not None:
            logger.info(
                "  📦 Checkpoint output provided: %s...", str(checkpoint_output)[:200]
            )

        def restore(flow: Any, previous_output: Any, *, listener: bool) -> Any:
            logger.info("Method: %s", method_name)
            logger.info("This crew was already completed in a previous execution")
            # The checkpoint output from the database (passed by the flow
            # builder), else what a persisted state holds (a listener's own
            # input last), else the placeholder.
            output = restored_output(
                flow,
                checkpoint_output,
                method_name=method_name,
                crew_name=crew_name,
                crew_sequence=crew_sequence,
                previous_output=previous_output,
            )
            store_restored_output(
                flow, output, method_name, crew_name, as_previous=listener
            )
            _emit_checkpoint_restored(crew_name, output)
            logger.info("=" * 80)
            return output

        if is_starting_point:

            @start()
            async def skipped_starting_method(self: Any) -> Any:
                logger.info("=" * 80)
                logger.info(
                    "⏭️  CHECKPOINT RESUME: Skipping crew '%s' (sequence: %s)",
                    crew_name,
                    crew_sequence,
                )
                return restore(self, None, listener=False)

            # Set metadata on both wrapper AND wrapped function
            skipped_starting_method.__name__ = method_name
            skipped_starting_method.__qualname__ = method_name
            skipped_starting_method._meth.__name__ = method_name
            skipped_starting_method._meth.__qualname__ = method_name
            return skipped_starting_method

        @listen(method_condition)
        async def skipped_listener_method(
            self: Any, previous_output: Any = None
        ) -> Any:
            logger.info("=" * 80)
            logger.info(
                "⏭️  CHECKPOINT RESUME: Skipping listener crew '%s' (sequence: %s)",
                crew_name,
                crew_sequence,
            )
            logger.info("Listening to: %s", method_condition)
            logger.info(
                "Previous output received: %s...",
                str(previous_output)[:200] if previous_output else "None",
            )
            return restore(self, previous_output, listener=True)

        # Set metadata on both wrapper AND wrapped function
        skipped_listener_method.__name__ = method_name
        skipped_listener_method.__qualname__ = method_name
        skipped_listener_method._meth.__name__ = method_name
        skipped_listener_method._meth.__qualname__ = method_name
        return skipped_listener_method

    # The HITL gate lives in flow_hitl_gate; kept here so every flow method is
    # built through this one factory.
    create_hitl_gate_method = staticmethod(create_hitl_gate_method)
