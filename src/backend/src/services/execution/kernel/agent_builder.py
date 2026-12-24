from src.utils.model_config import DEFAULT_ENGINE_MODEL

"""Shared agent-build logic used by BOTH the crew path
(``agent_adapter.create_agent``) and the flow path
(``flow.modules.agent_adapter``).

Single source of truth for:
- ``build_agent_llm`` — build the agent's LLM through the ACTIVE ENGINE's binding,
  with explicit ``group_id`` (multi-tenant isolation) + temperature override, the
  exact approach the crew path uses. A flow is just composed crews, so flow agents
  must build their LLMs the same way rather than via a divergent ``get_llm`` call.
- ``build_agent_kwargs`` — assemble the kwargs dict handed to the binding's
  ``build_agent``. The dict is engine-neutral; each binding owns the translation
  onto its own runtime (see ``services/execution/harnesses/binding.py``).

The security preamble is injected by the CALLER
(``agent_adapter.inject_security_preamble``) right after ``build_agent_kwargs``
returns, so each path keeps its own ``[SECURITY]`` log line while the injection
itself stays shared (Phase 1).
"""
import re  # noqa: E402 - import follows module initialization
from typing import (  # noqa: E402 - import follows module initialization
    Any,
    Dict,
    List,
    Optional,
)

from src.core.llm.output_cap import (  # noqa: E402 - import follows module initialization
    output_cap,
)
from src.core.logger import (  # noqa: E402 - import follows module initialization
    LoggerManager,
)
from src.core.process_role import (  # noqa: E402 - import follows module initialization
    in_run_subprocess,
)
from src.services.execution.harnesses import (  # noqa: E402 - import follows module initialization
    active_harness,
)
from src.services.execution.harnesses.binding import (  # noqa: E402 - import follows module initialization
    Capability,
)
from src.services.execution.kernel.agent_plan import (  # noqa: E402 - import follows module initialization
    add_plan_tool,
)
from src.services.execution.kernel.agent_security import (  # noqa: E402 - import follows module initialization
    inject_security_preamble,
)
from src.services.execution.kernel.agent_skills import (  # noqa: E402 - import follows module initialization
    inject_skills,
)
from src.services.execution.kernel.skill_tool_context import (  # noqa: E402 - import follows module initialization
    AGENT_ATTR as SKILL_TOOL_CONTEXT_ATTR,
)
from src.services.settings import (  # noqa: E402 - import follows module initialization
    engine_settings,
)

logger = LoggerManager.get_instance().crew


def redact_llm_repr(llm: Any) -> str:
    """LLM repr safe for user-downloadable execution logs.

    CrewAI's LLM repr prints ``api_key='dapi…'`` in cleartext; execution logs
    are downloadable from the UI, so the credential must never land in them.
    Shared by both the crew and flow agent builders.
    """
    return re.sub(r"api_key='[^']*'", "api_key='***REDACTED***'", repr(llm))


# Optional Agent params copied from the spec verbatim when present and not None.
# Mirrors agent_adapter.create_agent / flow agent_adapter exactly.
# NOTE: 'reasoning' / 'max_reasoning_attempts' are deliberately NOT here. Kasal's
# reasoning control is no longer a prompted plan/replan loop — it maps onto the
# MODEL's native reasoning budget on the agent's own LLM (see
# _apply_reasoning_effort below), so there is nothing agent-shaped to pass through.
_ADDITIONAL_AGENT_PARAMS = [
    "max_iter",
    "max_rpm",
    "max_execution_time",
    "code_execution_mode",
    "max_context_window_size",
    "max_tokens",
    # Date awareness settings (CrewAI 1.9+) — inject current date into agent context
    "inject_date",
    "date_format",
]

# Effort used when the reasoning toggle is on but no explicit level was chosen.
DEFAULT_REASONING_EFFORT = "low"

#: Seconds one agent may spend inside a single LLM call chain before the engine
#: stops it (``src.core.llm.transport.completion._execution_budget``). 0 disables it.
#:
#: The round cap alone was not enough. An agent searching for something its
#: knowledge base does not contain rephrases the query every round; with
#: max_iter=25 and ~5s per search that is two minutes of a run producing
#: nothing, and the failure it eventually raises ("Tool-calling did not converge
#: within 25 rounds") describes the symptom rather than the cause. A wall clock
#: bounds the wasted time regardless of how cheap each round is.
#:
#: Generous on purpose: a legitimate research turn with slow tools must not be
#: cut off. An explicit ``max_execution_time`` on the agent always wins.
#: The value comes from Configuration → Engines (``engine_settings``; it replaced
#: the KASAL_AGENT_MAX_EXECUTION_TIME env var) and is read per build, so a
#: change applies to the next run. This name is the built-in default.
DEFAULT_AGENT_MAX_EXECUTION_TIME = engine_settings.DEFAULT_AGENT_MAX_EXECUTION_TIME


def _apply_reasoning_effort(llm: Any, spec: Dict[str, Any], label: str = "") -> None:
    """Put the resolved reasoning budget on the agent's own LLM, when supported.

    Kasal's reasoning control (sidebar "Reasoning" → effort) is a THINKING BUDGET,
    not a planner: the engine has no plan/replan loop. ``reasoning_effort`` is
    emitted by ``src.core.llm.transport.completion`` as ``reasoning_effort`` on Chat
    Completions and as ``reasoning: {"effort": ...}`` on the Responses API.

    Capability-gated: models that do not accept the parameter would 400 on strict
    gateways, so for them the effort is dropped with a debug log and the run
    behaves exactly as before. Never raises — a reasoning preference must not be
    able to fail an execution.
    """
    if llm is None or isinstance(llm, str):
        return
    if not spec.get("reasoning"):
        return
    try:
        _apply_reasoning_effort_unsafe(llm, spec, label)
    except Exception as e:  # a reasoning preference must never fail a run
        logger.debug(f"Could not apply reasoning effort for agent {label}: {e}")


def _apply_thinking_overrides(llm: Any, spec: Dict[str, Any], label: str = "") -> None:
    """Let an AGENT override the model row's Anthropic thinking settings.

    The model row is the workspace default; an agent states a value to override
    just that knob and leaves it blank to inherit — the same contract as the
    existing temperature override, so there is one rule to learn.

    Model-aware by construction rather than by validation here: the transport's
    ``_thinking_for`` picks the request shape from ``thinking_mode(model)``, so a
    budget set against an adaptive model is carried but never sent, and an effort
    set against a manual model is likewise ignored. That matters because sending
    the wrong one is a hard 400 on a real run, and an agent spec can outlive the
    model it was written for (a model swap must not start failing requests).

    Never raises: a thinking preference must not be able to fail an execution.
    """
    if llm is None or isinstance(llm, str):
        return
    try:
        budget = spec.get("thinking_budget_tokens")
        if budget is not None:
            llm.thinking_budget_tokens = int(budget)
            logger.info(
                f"Agent {label} overrides thinking budget: {int(budget)} tokens"
            )
        # Two names on purpose. The agent COLUMN is `reasoning_effort`, matching
        # ModelConfig so the override reads like the thing it overrides; the
        # transport attribute is `thinking_effort`, because on Anthropic it steers
        # `thinking` rather than the `reasoning_effort` request field. Accept
        # either from the spec so neither name has to win, and a payload built
        # against one does not silently no-op.
        effort = spec.get("reasoning_effort") or spec.get("thinking_effort")
        if effort:
            from src.core.llm.model_capabilities import (
                ReasoningStyle,
                allowed_efforts,
                model_capability,
            )

            # Validated against THIS model's accepted set: the scales differ per
            # model (five distinct ones across the catalogue), so "high" being
            # valid for one model says nothing about another.
            accepted = allowed_efforts(getattr(llm, "model", None))
            value = str(effort).strip().lower()
            if value in accepted:
                llm.thinking_effort = value
                capability = model_capability(getattr(llm, "model", None))
                if capability and capability.style == ReasoningStyle.REASONING_EFFORT:
                    llm.reasoning_effort = value
                logger.info(f"Agent {label} overrides thinking effort: {value!r}")
            else:
                logger.info(
                    f"Ignoring thinking effort {effort!r} for agent {label}; "
                    f"model {getattr(llm, 'model', '?')} accepts {accepted or 'none'}"
                )
    except Exception as e:  # noqa: BLE001 — a preference must never fail a run
        logger.debug(f"Could not apply thinking overrides for agent {label}: {e}")


def _apply_output_cap_override(llm: Any, spec: Dict[str, Any], label: str = "") -> None:
    """Let an AGENT override the model row's max output tokens.

    Same contract as the temperature and thinking overrides: a value on the
    agent replaces the model's ``max_output_tokens`` for that agent only; blank
    inherits. Until this existed the field was accepted end to end and read by
    nothing — the run payload carried ``max_tokens``, the kernel put it on
    ``runtime.Agent.max_tokens``, and the LLM kept the catalogue value. Observed
    on a research run whose wrap-up spent its whole 8,192-token catalogue
    allowance thinking; the only lever was the workspace-wide model row.

    Written onto whichever field the built client already carries: LLMManager
    builds GPT-5-family clients with ``max_completion_tokens`` (they reject
    ``max_tokens``) and everything else with ``max_tokens`` — the split
    ``core.llm.output_cap`` describes. Overriding the field that is set keeps
    the request on the parameter the endpoint accepts.

    Never raises: a size preference must not be able to fail an execution.
    """
    if llm is None or isinstance(llm, str):
        return
    value = spec.get("max_tokens")
    if value is None:
        return
    try:
        cap = int(value)
        if cap <= 0:
            return
        field = (
            "max_completion_tokens"
            if getattr(llm, "max_completion_tokens", None)
            else "max_tokens"
        )
        setattr(llm, field, cap)
        logger.info(f"Agent {label} overrides max output tokens: {cap} ({field})")
    except Exception as e:  # noqa: BLE001 — a preference must never fail a run
        logger.debug(f"Could not apply max output tokens for agent {label}: {e}")


def _apply_reasoning_effort_unsafe(llm: Any, spec: Dict[str, Any], label: str) -> None:
    """Body of :func:`_apply_reasoning_effort`; see it for the contract."""
    from src.core.llm.request_params import (
        VALID_REASONING_EFFORTS,
        model_supports_reasoning_effort,
    )

    rc = spec.get("reasoning_config") or {}
    effort = rc.get("reasoning_effort") or DEFAULT_REASONING_EFFORT
    effort = str(effort).strip().lower()

    # Prefer the RESOLVED provider model on the built LLM (e.g. 'databricks/gpt-5-2',
    # 'openai/gpt-5.2') and fall back to the spec's model key.
    model_name = getattr(llm, "model", None)
    if not isinstance(model_name, str) or not model_name:
        spec_llm = spec.get("llm")
        model_name = spec_llm.get("model") if isinstance(spec_llm, dict) else spec_llm

    from src.core.llm.model_capabilities import allowed_efforts

    accepted = allowed_efforts(model_name)
    valid = accepted or VALID_REASONING_EFFORTS
    if effort not in valid:
        logger.info(
            f"Ignoring reasoning effort {effort!r} for agent {label}; "
            f"model {model_name!r} accepts {valid}"
        )
        return

    if not model_supports_reasoning_effort(model_name):
        # INFO, not debug: the user explicitly asked for a reasoning budget and
        # is not getting one. At debug this was invisible, so the setting looked
        # applied and the run looked identical — with nothing anywhere saying why.
        logger.info(
            f"Model {model_name!r} has no native reasoning budget — "
            f"reasoning_effort={effort!r} has no effect for agent {label}"
        )
        return

    llm.reasoning_effort = effort
    logger.info(
        f"Reasoning budget for agent {label}: reasoning_effort={effort!r} on model {model_name}"
    )


async def build_agent_llm(
    spec: Dict[str, Any],
    *,
    group_id: Optional[str],
    default_model: str = DEFAULT_ENGINE_MODEL,
    label: str = "",
) -> Any:
    """Build a CrewAI-compatible LLM for an agent the way the crew path always has.

    ``spec`` is a plain dict that may carry ``llm`` (model-name string or a
    ``{'model': ..., **overrides}`` dict) and ``temperature`` (raw 0-100, converted
    to 0.0-1.0 here). ``group_id`` is REQUIRED for multi-tenant isolation — a
    missing group raises rather than silently using an unscoped model.
    ``default_model`` is the per-path default (crew: gpt-4o; flow:
    databricks-llama-4-maverick). Returns the configured LLM, or a model-name
    fallback if configuration fails (never silently drops the isolation error).

    When ``spec['reasoning']`` is set, the resolved reasoning budget
    (``spec['reasoning_config']['reasoning_effort']``) is stamped onto the built
    LLM for models that natively support it — see ``_apply_reasoning_effort``.
    """
    engine = active_harness()

    llm = None
    try:
        if "llm" in spec:
            if isinstance(spec["llm"], str):
                model_name = spec["llm"]
                logger.info(
                    f"Configuring agent {label} LLM via the {engine.name} engine "
                    f"for model: {model_name}"
                )
                temperature = None
                if spec.get("temperature") is not None:
                    # Convert from 0-100 to 0.0-1.0 range
                    temperature = spec["temperature"] / 100.0
                    logger.info(
                        f"Using temperature override {temperature} for agent {label}"
                    )
                if not group_id:
                    raise ValueError("group_id is REQUIRED for LLM configuration")
                llm = await engine.build_llm(model_name, group_id, temperature)
                logger.info(
                    f"Successfully configured LLM for agent {label} using model: {model_name}"
                )
            elif isinstance(spec["llm"], dict):
                llm_config = spec["llm"]
                model_name = llm_config.get("model", default_model)
                temperature = None
                if spec.get("temperature") is not None:
                    temperature = spec["temperature"] / 100.0
                    logger.info(
                        f"Using temperature override {temperature} for agent {label}"
                    )
                if not group_id:
                    raise ValueError("group_id is REQUIRED for LLM configuration")
                # The binding handles provider prefix, API key/base, DatabricksRetryLLM,
                # GPT-5 params, temperature-rejection and telemetry headers — on
                # BOTH engines, deliberately: switching engine must not quietly
                # switch provider behaviour along with it.
                llm = await engine.build_llm(model_name, group_id, temperature)
                # Apply any additional overrides from llm_config (e.g. top_p, stop, max_tokens)
                skip_keys = {"model"}  # already handled by the binding
                for key, value in llm_config.items():
                    if key not in skip_keys and value is not None:
                        setattr(llm, key, value)
                logger.info(
                    f"Created LLM instance for agent {label} with model {model_name}"
                )
        else:
            # Use default model
            logger.info(f"No LLM specified for agent {label}, using default")
            if not group_id:
                raise ValueError("group_id is REQUIRED for LLM configuration")
            llm = await engine.build_llm(default_model, group_id)
    except ValueError:
        # Missing group_id is a multi-tenant isolation violation — never fall back
        # to an unscoped model string, surface it instead.
        raise
    except Exception as e:
        # Fallback to simple string if configuration fails
        logger.error(f"Error configuring LLM: {e}")
        llm = spec.get("llm", default_model)
        from src.services.decisions.model_selection import is_auto

        if is_auto(llm):
            # A bare "auto" is not a model: CrewAI would build a native OpenAI
            # client from it. configure_kasal_llm resolves it, so this failed.
            raise
        logger.warning(f"Using string model name as fallback for agent {label}: {llm}")

    # In an execution subprocess, opt the LLM into streamed completions so the
    # engine emits LLMStreamChunkEvent per delta — the event pipe forwards
    # coalesced chunks to the parent's SSE for live typing in the UI. Both the
    # Chat Completions and Responses API adapters honor this flag. Kill-switch:
    # Configuration → Engines → Advanced → Chat.
    if (
        in_run_subprocess()
        and engine_settings.setting("crew_token_streaming")
        and llm is not None
        and not isinstance(llm, str)
    ):
        try:
            llm.stream = True
        except Exception as stream_err:  # noqa: BLE001
            logger.debug(f"Token streaming not enabled for agent {label}: {stream_err}")

    # Reasoning = the model's native thinking budget, applied to the agent's own LLM.
    catalog_output_cap = output_cap(llm)
    from src.services.execution.kernel.agent_effort import apply_execution_effort

    if not spec.get("execution_effort_override"):
        apply_execution_effort(llm, spec, label, catalog_output_cap)
    _apply_reasoning_effort(llm, spec, label=label)
    _apply_thinking_overrides(llm, spec, label=label)
    _apply_output_cap_override(llm, spec, label=label)
    if spec.get("execution_effort_override"):
        apply_execution_effort(llm, spec, label, catalog_output_cap)

    # What this agent will actually run with, logged HERE so all three paths
    # report it identically — chat, crew and flow all reach this function, and
    # only the flow path used to print anything. `output_cap` reads whichever
    # field carries the ceiling: GPT-5 models take max_completion_tokens, so
    # reading max_tokens alone reported "not set" for a model capped at 128k.
    logger.info(
        f"[llm] agent {label or '<unnamed>'}: model={getattr(llm, 'model', 'unknown')} "
        f"max_output={output_cap(llm)} stream={getattr(llm, 'stream', False)}"
    )

    return llm


def build_agent_kwargs(
    spec: Dict[str, Any],
    tools: List[Any],
    llm: Any,
    *,
    label: str = "",
) -> Dict[str, Any]:
    """Assemble the kwargs dict for ``crewai.Agent`` from a normalized agent spec.

    ``spec`` is a plain dict with crew-style keys (``role``/``goal``/``backstory``
    required; ``verbose``/``allow_delegation``/``cache``/``max_retry_limit`` and the
    optional params + templates read with the same defaults the crew path uses).
    Does NOT inject the security preamble — the caller does that next via
    ``inject_security_preamble`` so each path keeps its own log line.
    """
    from src.core.llm.effort import agent_effort_defaults

    spec = agent_effort_defaults(spec)
    agent_kwargs: Dict[str, Any] = {
        "role": spec["role"],
        "goal": spec["goal"],
        "backstory": spec["backstory"],
        "tools": tools or [],
        "llm": llm,
        "verbose": spec.get("verbose", True),
        "allow_delegation": spec.get("allow_delegation", False),
        "cache": spec.get("cache", False),
        # SECURITY: Always force allow_code_execution to False for safety
        "allow_code_execution": False,  # Hardcoded to False - ignoring spec
        "max_retry_limit": spec.get("max_retry_limit", 3),
        "use_system_prompt": True,
        "respect_context_window": True,
    }

    # NOTE: 'memory' is deliberately NOT propagated to the CrewAI Agent. In
    # CrewAI 1.10+, ``Agent(memory=True)`` builds a per-agent OpenAI-backed default
    # Memory that OVERRIDES the crew's configured Databricks/Lakebase Memory
    # (``getattr(agent, "memory") or self._memory``), so the memory tools would hit
    # OpenAI. Memory is configured once at the CREW level and inherited by agents.
    for param in _ADDITIONAL_AGENT_PARAMS:
        if spec.get(param) is not None:
            agent_kwargs[param] = spec[param]
            logger.info(
                f"Setting agent parameter '{param}' to {spec[param]} for agent {label}"
            )

    # Bound the wasted time when an agent cannot converge — see
    # DEFAULT_AGENT_MAX_EXECUTION_TIME. Only when the spec did not set one.
    if (
        "max_execution_time" not in agent_kwargs
        and (default_time := engine_settings.agent_max_execution_time()) > 0
    ):
        agent_kwargs["max_execution_time"] = default_time
        logger.info(
            f"Applying default max_execution_time=" f"{default_time}s for agent {label}"
        )

    # Log settings that came from a DEFAULT rather than the spec. The loop above
    # only reports what the spec set, so anything defaulted was invisible in
    # every log and trace we keep — and the assembled system prompt, where the
    # date actually lands, is not recorded anywhere either. That combination is
    # why "is inject_date working?" had no answer short of reading the source.
    #
    # Date awareness is the case that matters: no generated crew sets it (the
    # generation templates tell the model to omit platform defaults), so it is
    # ALWAYS defaulted and therefore was never once logged.
    date_source = "spec" if spec.get("inject_date") is not None else "default"
    logger.info(
        f"Date awareness for agent {label}: "
        f"inject_date={agent_kwargs.get('inject_date', True)} (from {date_source}), "
        f"date_format={agent_kwargs.get('date_format', '%Y-%m-%d')}"
    )

    # NOTE: reasoning is NOT an Agent kwarg. Kasal's reasoning control is the model's
    # native thinking budget and is applied to the agent's LLM in build_agent_llm
    # (_apply_reasoning_effort). The engine has no plan/replan loop, so Agent's inert
    # planning / planning_config / reasoning fields are deliberately never set.

    # Handle prompt templates. CrewAI's Agent field names are system_template /
    # prompt_template / response_template — the old system_prompt / task_prompt /
    # format_prompt names are NOT Agent fields and were silently dropped by
    # Pydantic, so custom templates (and the security preamble) never reached the LLM.
    if spec.get("system_template"):
        agent_kwargs["system_template"] = spec["system_template"]
    if spec.get("prompt_template"):
        agent_kwargs["prompt_template"] = spec["prompt_template"]
    if spec.get("response_template"):
        agent_kwargs["response_template"] = spec["response_template"]
    # CrewAI only honors custom templates when BOTH system_template and
    # prompt_template are present — supply a passthrough user template when only
    # the system one was configured.
    if agent_kwargs.get("system_template") and not agent_kwargs.get("prompt_template"):
        agent_kwargs["prompt_template"] = "{{ .Prompt }}"

    return agent_kwargs


async def build_agent(
    spec: Dict[str, Any],
    tools: List[Any],
    *,
    group_id: Optional[str],
    default_model: str = DEFAULT_ENGINE_MODEL,
    label: str = "",
    extra_kwargs: Optional[Dict[str, Any]] = None,
    custom_attrs: Optional[Dict[str, Any]] = None,
) -> Any:
    """Construct a fully-built ``crewai.Agent`` from a normalized spec + already-
    resolved tools. The SINGLE agent builder both paths call:
    ``agent_adapter.create_agent`` (crew) and
    ``flow.modules.agent_adapter.configure_agent_and_tools`` (flow). The paths
    differ only in how they SOURCE tools and normalize their native inputs into
    ``spec`` — the build itself lives here.

    Steps: build the LLM (the binding's ``build_llm`` with explicit group_id +
    temperature) → assemble kwargs → inject the security preamble → merge any
    path-specific ``extra_kwargs`` (e.g. flow's ``config``) → construct the Agent
    → set path-specific ``custom_attrs`` (e.g. ``_agent_key`` /
    ``_kasal_memory_disabled``).
    """
    llm = await build_agent_llm(
        spec, group_id=group_id, default_model=default_model, label=label
    )
    # LLM repr includes the api_key; execution logs are user-downloadable → redact.
    logger.info(f"Final LLM configuration for agent {label}: {redact_llm_repr(llm)}")

    agent_kwargs = build_agent_kwargs(spec, tools, llm, label=label)

    # SECURITY: prompt-injection hardening preamble (shared, so the two paths
    # can never diverge).
    injected_into = inject_security_preamble(agent_kwargs)
    logger.info(
        f"[SECURITY] preamble injected into {injected_into} for agent '{label}', "
        f"starts with: {agent_kwargs[injected_into][:300]!r}"
    )

    # Agent Skills: the tier-1 block plus the tools that read tiers 2 and 3.
    # After the preamble so the security instructions still lead the prompt, and
    # in the kernel so chat, crew and flow all get it from one place.
    #
    # Logged unconditionally, including the zero case. Whether a skill attached
    # is the first question asked of a run that ignored one, and inferring it
    # from the absence of a line is how three rounds of debugging went past it.
    skill_tool_context: Dict[str, str] = {}
    attached = await inject_skills(
        agent_kwargs,
        spec,
        group_id=group_id,
        label=label,
        tool_context=skill_tool_context,
    )
    logger.info(
        f"[skills] agent '{label}': requested={spec.get('skills') or []} "
        f"attached={attached} tools={[getattr(t, 'name', '?') for t in agent_kwargs.get('tools') or []]}"
    )

    # The agent's own plan for whatever task it is given. Engine machinery, so
    # it is attached here rather than selected — see kernel/agent_plan.py.
    #
    # Only for a harness that declares it. The tool is written for Kasal's
    # executor — one tool call per round, the plan carried in the conversation
    # that executor owns — and CrewAI's agent executor plans its own way. Giving
    # it both produced the failure the tool exists to prevent: 28 `todo` calls
    # in one run without a single item written.
    harness = active_harness()
    if Capability.AGENT_PLAN in harness.capabilities():
        add_plan_tool(agent_kwargs, label=label)
    else:
        logger.debug(
            "[plan] agent '%s': the %s harness does not take the plan tool",
            label,
            harness.name.value,
        )

    if extra_kwargs:
        agent_kwargs.update(extra_kwargs)

    # Through the engine layer rather than `Agent(**kwargs)`: which runtime this
    # becomes is an operator setting, and this is the single place where BOTH the
    # crew and the flow path construct an agent.
    agent = active_harness().build_agent(**agent_kwargs)
    # Path-specific custom attributes set via object.__setattr__ to bypass
    # Pydantic validation (e.g. _agent_key for crew, _kasal_memory_disabled for flow).
    for attr, value in (custom_attrs or {}).items():
        object.__setattr__(agent, attr, value)
    # Skill text for tool parameters, carried to the task's tools — those are
    # built after the agent (see kernel/skill_tool_context.py).
    if skill_tool_context:
        object.__setattr__(agent, SKILL_TOOL_CONTEXT_ATTR, skill_tool_context)
    return agent
