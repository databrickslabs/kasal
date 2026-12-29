"""One flow crew's run: the steps a starting-point crew and a listener crew share.

Both kinds of flow method build a crew from their tasks, take its memory, process
and verbose settings from the crew row and its agents, run the assembly-time
security checks, wire the execution callbacks and the trace context, kick it off
under the flow's crew timeout and store what it answered in the flow state. They
did this in two copies of about 450 lines each, inside the closures of
``FlowMethodFactory``; these are the named steps both now call.

The harness is a parameter, not looked up here: the closures in ``flow_methods``
resolve ``active_harness()`` once and pass it on, so a run builds every part of a
crew on the same binding.
"""

import asyncio
import json
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Optional, Protocol, runtime_checkable

from src.core.llm.output_cap import output_cap
from src.core.logger import LoggerManager
from src.services.execution.harnesses.binding import HarnessBinding
from src.services.execution.run_timeout import flow_crew_kickoff_timeout
from src.services.flow_builder.modules.flow_conditions import state_snapshot

logger = LoggerManager.get_instance().flow

#: ``create_execution_callbacks``: (step_callback, task_callback) for one job.
CallbackFactory = Callable[..., tuple[object, object]]


@runtime_checkable
class FlowState(Protocol):
    """A flow's state: a dict, or the typed state model that answers like one."""

    def __getitem__(self, key: str) -> object: ...

    def __setitem__(self, key: str, value: object) -> None: ...

    def get(self, key: str, default: object = None) -> object: ...


class FlowCrew(Protocol):
    """What a flow method does with the crew a harness built."""

    step_callback: object
    task_callback: object

    def kickoff_async(self, inputs: Mapping[str, object]) -> Awaitable[object]: ...


def flow_state(flow: object) -> Optional[FlowState]:
    """``flow.state`` when the flow has one to write to."""
    state = getattr(flow, "state", None)
    return state if isinstance(state, FlowState) else None


def crew_inputs_from_state(flow: object) -> dict[str, object]:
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
    snapshot: dict[str, object] = state_snapshot(getattr(flow, "state", None))
    return {
        key: value
        for key, value in snapshot.items()
        if key != "id"  # the checkpoint handle, never something a task reads
    }


def _role(agent: object) -> str:
    return str(getattr(agent, "role", "Unknown"))


# ---------------------------------------------------------------------------
# The crew's agents and settings
# ---------------------------------------------------------------------------


def agents_by_role(tasks: Sequence[object]) -> list[object]:
    """One agent per role, in task order: a starting-point crew's agents."""
    agents: list[object] = []
    roles: set[str] = set()
    for task in tasks:
        agent = getattr(task, "agent", None)
        if not agent:
            continue
        role = _role(agent)
        if role in roles:
            continue
        agents.append(agent)
        roles.add(role)
        logger.info("  Agent: %s", role)
    return agents


def log_agents_without_tools(agents: Sequence[object]) -> None:
    for agent in agents:
        if not getattr(agent, "tools", None):
            logger.info(
                "Agent %s has no tools assigned but will continue with execution",
                _role(agent),
            )


def log_task_dependencies(tasks: Sequence[object]) -> None:
    for idx, task in enumerate(tasks):
        description = str(getattr(task, "description", ""))
        if len(description) > 50:
            description = description[:50] + "..."
        context = getattr(task, "context", None)
        if isinstance(context, list) and context:
            logger.info(
                "  Task %d: %s (depends on %d previous task(s))",
                idx,
                description,
                len(context),
            )
        else:
            logger.info("  Task %d: %s (no dependencies)", idx, description)


def crew_memory_enabled(
    crew_data: object, agents: Sequence[object], crew_label: str
) -> bool:
    """Whether the crew runs with memory.

    Off when every agent has memory disabled (``_kasal_memory_disabled``, set at
    agent build: the engine's Agent keeps no memory field), whatever the crew row
    says; else the crew row's ``memory`` when it is set; else on.
    """
    configured = getattr(crew_data, "memory", None) if crew_data else None
    if configured is not None:
        logger.info("%s memory setting from configuration: %s", crew_label, configured)
    enabled: list[str] = []
    disabled: list[str] = []
    for agent in agents:
        if getattr(agent, "_kasal_memory_disabled", False):
            disabled.append(_role(agent))
        else:
            enabled.append(_role(agent))
    logger.info(
        "%s memory: enabled for %s, disabled for %s", crew_label, enabled, disabled
    )
    if disabled and not enabled:
        logger.info(
            "All agents have memory disabled (%s) - %s memory is off",
            disabled,
            crew_label,
        )
        return False
    if configured is False:
        logger.info("%s memory explicitly disabled in configuration", crew_label)
        return False
    return True


def crew_process(harness: HarnessBinding, crew_data: object, crew_label: str) -> object:
    """The crew row's process as the harness's enum; sequential by default."""
    process = getattr(crew_data, "process", None) if crew_data else None
    if not process:
        logger.info("Using default sequential process for %s", crew_label)
        return harness.process("sequential")
    if isinstance(process, str) and process.lower() == "hierarchical":
        logger.info("Using hierarchical process for %s from configuration", crew_label)
        return harness.process("hierarchical")
    logger.info("Using sequential process for %s from configuration", crew_label)
    return harness.process("sequential")


def crew_kwargs_for(
    harness: HarnessBinding,
    *,
    name: str,
    agents: list[object],
    tasks: list[object],
    crew_data: object,
    crew_label: str,
) -> dict[str, object]:
    """The harness-neutral kwargs a flow crew is built from.

    No ``planning``: the prose planner is gone, so a legacy crew row carrying
    ``planning=True`` must not resolve a planner LLM. No crew-level reasoning
    either: it is each agent's LLM budget, applied when the agent is built.
    """
    verbose = getattr(crew_data, "verbose", None) if crew_data else None
    process = crew_process(harness, crew_data, crew_label)
    memory = crew_memory_enabled(crew_data, agents, crew_label)
    logger.info("📋 %s '%s': memory=%s, process=%s", crew_label, name, memory, process)
    return {
        "name": name,
        "agents": agents,
        # ALL tasks: the crew respects task.context for the order they run in.
        "tasks": tasks,
        "verbose": True if verbose is None else verbose,
        "process": process,
        "memory": memory,
    }


def build_flow_crew(
    harness: HarnessBinding, crew_kwargs: dict[str, object]
) -> FlowCrew:
    crew: FlowCrew = harness.build_crew(**crew_kwargs)
    logger.info("Crew built from kwargs: %s", sorted(crew_kwargs))
    return crew


# ---------------------------------------------------------------------------
# Before the kickoff
# ---------------------------------------------------------------------------


def prepare_crew_run(
    crew: FlowCrew,
    crew_kwargs: dict[str, object],
    *,
    context: str,
    callbacks: Optional[Mapping[str, object]],
    create_execution_callbacks: CallbackFactory,
    group_context: object,
    group_id: Optional[str],
) -> Optional[str]:
    """Security checks, execution callbacks and trace context; returns the job id.

    Flow crews are built here, not through CrewPreparation, so the shared security
    helper is called explicitly: both paths get identical protection. It catches
    its own failures, as does the callback factory, so neither is wrapped here.
    """
    from src.services.execution.kernel.trace_context import (
        attach_execution_trace_context,
    )
    from src.services.security.tool_capability_manifest import (
        run_crew_security_checks,
    )

    run_crew_security_checks(crew, context=context)

    given = callbacks.get("job_id") if callbacks else None
    job_id = str(given) if given else None
    if job_id:
        step_callback, task_callback = create_execution_callbacks(
            job_id=job_id, config={}, group_context=group_context, crew=crew
        )
        crew.step_callback = step_callback
        crew.task_callback = task_callback
        logger.info("Set execution callbacks on %s for job %s", context, job_id)
    else:
        logger.warning(
            "No job_id available for %s, skipping execution callbacks", context
        )

    # Tool and memory traces of a flow crew carry the job and group, as on the
    # crew path.
    attach_execution_trace_context(crew, crew_kwargs, group_id=group_id, job_id=job_id)
    return job_id


# ---------------------------------------------------------------------------
# The kickoff
# ---------------------------------------------------------------------------


def log_llm_configuration(agents: Sequence[object], crew_label: str) -> None:
    """The first agent's model, output ceiling and timeout, for truncation reports.

    Both ceilings count: a GPT-5 model carries its ceiling as
    ``max_completion_tokens``, so reading only ``max_tokens`` reported "None" for
    a model capped at 128k.
    """
    llm = getattr(agents[0], "llm", None) if agents else None
    if not llm:
        return
    logger.info(
        "📊 %s LLM configuration: model=%s, max_output=%s, timeout=%s",
        crew_label,
        getattr(llm, "model", "unknown"),
        output_cap(llm),
        getattr(llm, "timeout", "not set"),
    )


def log_crew_result(result: object, crew_label: str) -> None:
    if not result:
        logger.warning("⚠️ %s kickoff returned None or an empty result", crew_label)
        return
    raw = getattr(result, "raw", None)
    if not raw:
        logger.info(
            "✅ %s kickoff completed - result type: %s, str length: %d",
            crew_label,
            type(result),
            len(str(result)),
        )
        return
    text = str(raw)
    logger.info(
        "✅ %s kickoff completed - result.raw length: %d chars", crew_label, len(text)
    )
    if len(text) > 400:
        logger.info("📄 %s result, first 200 chars: %s", crew_label, text[:200])
        logger.info("📄 %s result, last 200 chars: %s", crew_label, text[-200:])
    else:
        logger.info("📄 %s full result: %s", crew_label, text)


def serializable_result(result: object) -> object:
    """What the method returns: ``result.raw``, else ``str(result)``.

    The flow state is JSON-serialized after every method, and a CrewOutput is not
    JSON-serializable.
    """
    raw = getattr(result, "raw", None)
    if raw:
        return raw
    return str(result) if result is not None else None


async def kickoff_flow_crew(
    crew: FlowCrew,
    inputs: Mapping[str, object],
    agents: Sequence[object],
    *,
    crew_label: str,
    timeout_message: str,
) -> object:
    """Run ``crew`` under the flow crew timeout; its serializable result.

    ``inputs`` is the flow state: it is what interpolates the ``{placeholders}``
    in the crew's tasks.
    """
    limit = flow_crew_kickoff_timeout()
    start_time = time.time()
    try:
        log_llm_configuration(agents, crew_label)
        logger.info(
            "⏱️ Calling %s kickoff_async() with %.0f minute timeout...",
            crew_label,
            limit / 60,
        )
        result = await asyncio.wait_for(
            crew.kickoff_async(inputs=inputs), timeout=limit
        )
    except asyncio.TimeoutError as exc:
        # With the traceback: it names the timeout's true source (a run or agent
        # deadline vs a DB call hung on a dropped idle connection).
        logger.exception(
            "❌ %s execution timed out after %.2f seconds (limit: %.0fs)",
            crew_label,
            time.time() - start_time,
            limit,
        )
        raise TimeoutError(timeout_message) from exc
    except Exception:
        logger.exception(
            "❌ Error during %s kickoff after %.2f seconds",
            crew_label,
            time.time() - start_time,
        )
        raise
    logger.info(
        "⏱️ %s execution took %.2f seconds", crew_label, time.time() - start_time
    )
    log_crew_result(result, crew_label)
    return serializable_result(result)


# ---------------------------------------------------------------------------
# After the kickoff
# ---------------------------------------------------------------------------


def store_crew_output(
    state: FlowState, value: object, method_name: str, crew_name: Optional[str]
) -> None:
    """The output under the method's name and the crew's, for checkpoint resume:
    a skipped crew reads it back from there."""
    state[method_name] = value
    if crew_name:
        state[crew_name] = value
    logger.info(
        "📦 Stored crew output in state['%s'] and state['%s'] for checkpoint support",
        method_name,
        crew_name,
    )


def _as_object(value: object) -> Optional[dict[str, object]]:
    """``value`` as a JSON object: a dict, or a string that decodes to one."""
    if isinstance(value, dict):
        return value
    if isinstance(value, str) and value.strip().startswith("{"):
        try:
            decoded = json.loads(value)
        except ValueError:
            return None
        return decoded if isinstance(decoded, dict) else None
    return None


def capture_cicd_artifact(state: FlowState, crew_name: str, value: object) -> None:
    """Add the crew's CI/CD download, if it produced one, to ``_cicd_artifacts``.

    backend_flow injects every artifact in that list into the final result, not
    just the last crew's.
    """
    answer = _as_object(value)
    url = answer.get("cicd_download_url") if answer else None
    if not answer or not url:
        return
    artifact: dict[str, object] = {
        "cicd_download_url": url,
        "cicd_type": answer.get("cicd_type", ""),
        "cicd_name": answer.get("cicd_name", ""),
    }
    if "cicd_serialized_space" in answer:
        artifact["cicd_serialized_space"] = answer["cicd_serialized_space"]
    stored = state.get("_cicd_artifacts", [])
    existing = list(stored) if isinstance(stored, list) else []
    if not any(
        isinstance(a, dict) and a.get("cicd_download_url") == url for a in existing
    ):
        existing.append(artifact)
    state["_cicd_artifacts"] = existing
    logger.info(
        "📥 [CI/CD] Captured artifact from '%s': %s — %s",
        crew_name,
        artifact["cicd_type"],
        url,
    )
