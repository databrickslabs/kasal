"""What a run's unified ``Memory`` is constructed with.

``CrewMemoryService.configure_crew_memory_components`` builds one ``Memory``
(or ``GraphMemory``) per run; this module assembles its keyword arguments: the
tenant root scope, the decision policy, the embedder, the memory LLM, every
engine-side Memory Tuning knob, and the recall floor for the embedder the run
actually resolved. Scoring weights are NOT here: they belong to the storage
backend and reach it through ``MemoryBackendFactory._scoring_kwargs``.
"""

from collections.abc import Iterable
from typing import Dict, Mapping, Optional, SupportsFloat

from src.schemas.memory_backend import MemoryBackendConfig

# Only fields ``Memory`` declares. The scoring weights, half-life and relevance
# threshold belong to the STORAGE backend and reach it via
# MemoryBackendFactory._scoring_kwargs — handing them to Memory would be a
# silent drop (pydantic ignores unknown kwargs), which is exactly what these
# knobs used to suffer.
_ENGINE_TUNING_KNOBS = (
    "consolidation_threshold",
    "consolidation_limit",
    "default_importance",
    "confidence_threshold_high",
    "confidence_threshold_low",
    "complex_query_threshold",
    "exploration_budget",
    "query_analysis_threshold",
    "recall_max_drop",
    "write_screening",
    "forgetting_enabled",
    "superseded_retention_days",
    "episodic_ttl_days",
    "importance_floor",
    "supersession_enabled",
    "llm_consolidation_enabled",
)


def _embedder_provider(
    custom_embedder: object, embedder_config: object
) -> Optional[str]:
    """Which embedding provider a run resolved — the key the recall floor is chosen by.

    A resolved custom embedder (a callable / ``embed_documents`` object) is the
    Databricks one; otherwise the crew's provider-dict embedder names itself.
    """
    if callable(custom_embedder) or hasattr(custom_embedder, "embed_documents"):
        return "databricks"
    if isinstance(embedder_config, dict):
        provider = embedder_config.get("provider")
        return str(provider) if provider else None
    return None


def crew_llm_for_memory(crew_kwargs: Mapping[str, object]) -> Optional[object]:
    """Pick an LLM for memory analysis so we don't implicitly need OpenAI.

    Preference order: explicit crew ``manager_llm`` > first agent's ``llm``
    > ``None``. The async resolver normally supplies the configured model;
    this is the fallback when that resolution fails.
    """
    manager = crew_kwargs.get("manager_llm")
    if manager is not None:
        return manager
    agents = crew_kwargs.get("agents") or []
    if not isinstance(agents, Iterable):
        return None
    for agent in agents:
        llm: object = getattr(agent, "llm", None)
        if llm is not None:
            return llm
    return None


def _tuning_dict(memory_config: MemoryBackendConfig) -> Dict[str, object]:
    """The teamspace's Memory Tuning as a plain dict (empty when none is set)."""
    tuning = getattr(memory_config, "cognitive_config", None)
    if tuning is not None and hasattr(tuning, "model_dump"):
        dumped: Dict[str, object] = tuning.model_dump(exclude_none=True)
        return dumped
    return dict(tuning or {})


def build_memory_kwargs(
    group_id: str,
    crew_kwargs: Mapping[str, object],
    custom_embedder: object,
    memory_config: MemoryBackendConfig,
    memory_llm_override: Optional[object] = None,
) -> Dict[str, object]:
    """Assemble keyword arguments for the unified ``Memory`` class.

    Sources the embedder, LLM (to avoid OpenAI fallback), and
    scoring weights from ``memory_config.custom_config`` when present.
    """
    kwargs: Dict[str, object] = {}

    embedder = custom_embedder or crew_kwargs.get("embedder")
    if embedder is not None:
        kwargs["embedder"] = embedder

    # Root scope is ALWAYS the tenant boundary (/<group>) — semantic recall
    # spans the whole workspace. Per-session conversational recall is owned by
    # the chat-history preamble, NOT by narrowing memory to a session, so
    # session_id is intentionally not part of the scope. crew_id is never part
    # of the scope either (it changes per prompt and would wall each run off).
    kwargs["root_scope"] = f"/{group_id}"
    from src.services.decisions.memory import MemoryDecisions

    kwargs["decision_policy"] = MemoryDecisions(group_id)

    tuning_dict = _tuning_dict(memory_config)

    # ``memory_llm_model`` is a bare model key, NOT a Memory ctor param. Drop
    # it from the tuning kwargs and never pass it to Memory as a string:
    # CrewAI would build an unconfigured ``LLM(model=<name>)`` with no provider
    # prefix or credentials, which litellm routes to OpenAI (401 on the
    # placeholder key). Use the pre-resolved, fully-configured instance from
    # ``resolve_memory_llm_override``; otherwise fall back to the crew's LLM.
    tuning_dict.pop("memory_llm_model", None)
    memory_llm = (
        memory_llm_override
        if memory_llm_override is not None
        else crew_llm_for_memory(crew_kwargs)
    )
    if memory_llm is not None:
        kwargs["llm"] = memory_llm

    for key in _ENGINE_TUNING_KNOBS:
        if key in tuning_dict and tuning_dict[key] is not None:
            kwargs[key] = tuning_dict[key]

    kwargs["recall_min_score"] = _recall_floor(
        tuning_dict, custom_embedder, crew_kwargs.get("embedder")
    )
    return kwargs


def _recall_floor(
    tuning_dict: Mapping[str, object], custom_embedder: object, embedder_config: object
) -> float:
    """The recall floor: the teamspace's explicit value, else the embedder's default.

    Ollama's nomic-embed-text compresses the cosine scale, so the Databricks-
    calibrated 0.75 rejected a run's own previous output (measured 0.68).
    Decided HERE, where the embedder is known, so chat, agent builder and flow
    builder — on either harness — apply the same floor.
    """
    from src.services.memory.engine.memory import default_recall_min_score

    floor = tuning_dict.get("recall_min_score")
    if floor is None:
        return float(
            default_recall_min_score(
                _embedder_provider(custom_embedder, embedder_config)
            )
        )
    if not isinstance(floor, (SupportsFloat, str)):
        raise TypeError(f"recall_min_score must be a number, got {floor!r}")
    return float(floor)
