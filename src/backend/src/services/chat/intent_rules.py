"""Deterministic intent policy: the rules DispatcherService applies around the LLM.

Nothing here calls a model or the database. It turns a message into the facts the
classifier is given, decides the explicit single-entity guardrails, resolves a
surface's intent, narrows the requested tools to the enabled set, and builds the
cache key. ``DispatcherService`` owns the I/O and calls these in order.
"""

import hashlib
import logging
import re
from typing import Dict, List, Mapping, Optional, Sequence, Tuple, TypedDict

from src.schemas.dispatcher import DispatcherRequest, IntentType
from src.utils.user_context import GroupContext

from .intent_vocabulary import (
    AGENT_CREATION_PATTERNS,
    AGENT_KEYWORDS,
    CATALOG_KEYWORDS,
    CONFIGURE_KEYWORDS,
    CREW_KEYWORDS,
    EXECUTE_KEYWORDS,
    MULTI_AGENT_PATTERNS,
    MULTI_STEP_PATTERNS,
    TASK_ACTION_WORDS,
    TASK_CREATION_PATTERNS,
)

logger = logging.getLogger(__name__)


class SemanticAnalysis(TypedDict):
    """Factual observations about a message, handed to the LLM and kept on the result."""

    task_actions: List[str]
    agent_keywords: List[str]
    crew_keywords: List[str]
    execute_keywords: List[str]
    configure_keywords: List[str]
    catalog_keywords: List[str]
    has_multi_step: bool
    has_explicit_agent: bool
    has_explicit_task: bool
    has_configure_structure: bool
    semantic_hints: List[str]
    suggested_intent: str
    intent_scores: Dict[str, int]


def analyze_message_semantics(message: str) -> SemanticAnalysis:
    """Extract the keyword groups of ``message``. Factual only: no scoring."""
    msg_lower = message.lower()
    words = re.findall(r"\b\w+\b", msg_lower)
    word_set = set(words)

    task_actions = word_set.intersection(TASK_ACTION_WORDS)
    agent_keywords = word_set.intersection(AGENT_KEYWORDS)
    crew_keywords = word_set.intersection(CREW_KEYWORDS)
    execute_keywords = word_set.intersection(EXECUTE_KEYWORDS)
    configure_keywords = word_set.intersection(CONFIGURE_KEYWORDS)
    catalog_keywords = word_set.intersection(CATALOG_KEYWORDS)

    return {
        "task_actions": list(task_actions),
        "agent_keywords": list(agent_keywords),
        "crew_keywords": list(crew_keywords),
        "execute_keywords": list(execute_keywords),
        "configure_keywords": list(configure_keywords),
        "catalog_keywords": list(catalog_keywords),
        "has_multi_step": len(task_actions) > 1,
        "has_explicit_agent": bool(agent_keywords),
        "has_explicit_task": "task" in word_set,
        "has_configure_structure": bool(configure_keywords),
        "semantic_hints": [],
        "suggested_intent": "generate_crew",
        "intent_scores": {"generate_crew": 1},
    }


def explicit_creation_intent(message: str) -> Optional[str]:
    """Deterministic intent for UNAMBIGUOUS single-entity creation requests.

    "create a task" / "add a task"   -> generate_task
    "create an agent" / "make a bot" -> generate_agent

    Returns None for multi-step messages (those stay crew-first, even if the
    word "task"/"agent" appears) and for everything else (the LLM decides).
    This is a guardrail so a weak intent model can't misroute an explicit
    "create a task" into a crew plan — the chat default is heavily crew-biased,
    which small models over-apply.

    It is a SINGLE-entity guardrail only. A message asking for several agents
    ("create 4 agents…", "a crew with four specialized agents") must fall
    through to the LLM/crew default — forcing generate_agent there discards
    every agent but one.
    """
    msg = message.lower()
    # Multi-step workflows are crews even if "task"/"agent" appears.
    if any(re.search(p, msg) for p in MULTI_STEP_PATTERNS):
        return None
    if any(re.search(p, msg) for p in TASK_CREATION_PATTERNS):
        return IntentType.GENERATE_TASK.value
    if any(re.search(p, msg) for p in AGENT_CREATION_PATTERNS):
        # Plural / counted / enumerated agents are a crew, not one agent.
        if any(re.search(p, msg) for p in MULTI_AGENT_PATTERNS):
            return None
        return IntentType.GENERATE_AGENT.value
    return None


def resolve_surface_intent(
    message: str, current_intent: Optional[str], chat_mode: bool
) -> Tuple[str, Optional[str]]:
    """Apply the per-surface intent rule. Returns (intent, override_reason).

    - ChatMode (chat_mode=True): single-entity creation is NOT available here —
      task/agent intents collapse to generate_crew. (Commands like
      execute/configure/catalog are left untouched.) ChatMode always builds a crew.
    - AgentBuilder / crew canvas (chat_mode=False): an explicit "create a task"
      / "create an agent" deterministically routes to that generator, even when
      a weak intent model defaulted elsewhere.
    """
    if chat_mode:
        if current_intent in ("generate_task", "generate_agent"):
            return "generate_crew", f"chat_mode forces crew (was {current_intent})"
        return current_intent or "generate_crew", None
    forced = explicit_creation_intent(message)
    if forced and forced != current_intent:
        return forced, f"explicit creation (was {current_intent})"
    return current_intent or "generate_crew", None


def resolve_effective_tools(
    requested: Optional[List[str]], enabled_titles: Mapping[str, Optional[str]]
) -> List[str]:
    """Restrict the tools available to generation to the workspace's ENABLED set.

    - requested (client preference): keep only the ones actually enabled, so a
      stale/over-broad selection can't smuggle in a non-enabled tool. If the
      enabled set couldn't be resolved (empty, e.g. a transient error), fall
      back to the requested list rather than stripping everything.
    - no request: offer all enabled tools EXCEPT DatabricksKnowledgeSearchTool,
      which reads chat-uploaded docs — only meaningful with attachments (the
      frontend signals that by adding it to request.tools).
    """
    if requested:
        if not enabled_titles:
            return list(requested)
        ids: Dict[str, str] = (
            {
                str(tid): title
                for title, tid in enabled_titles.items()
                if tid is not None and title is not None
            }
            if isinstance(enabled_titles, dict)
            else {}
        )
        resolved = [ids.get(str(tool), tool) for tool in requested]
        return list(dict.fromkeys(tool for tool in resolved if tool in enabled_titles))
    return [t for t in enabled_titles if t != "DatabricksKnowledgeSearchTool"]


def build_tool_catalog(available_tools: Sequence[Mapping[str, str]]) -> str:
    """Format available tools into a prompt section for the LLM.

    Intent classification only needs to PICK tool names from a list — full
    descriptions added ~3.5k prompt tokens to EVERY chat message (downstream
    crew/task generation receives the full tool details anyway). Keep a short
    hint per tool for disambiguation.
    """
    max_desc = 100

    def _short(desc: str) -> str:
        desc = (desc or "").strip()
        return desc if len(desc) <= max_desc else desc[: max_desc - 1] + "…"

    lines = [
        f"- {t['title']}: {_short(t.get('description', ''))}" for t in available_tools
    ]
    return (
        "\n\nAvailable tools in the workspace:\n"
        + "\n".join(lines)
        + "\n\nBased on the user's request, include a 'suggested_tools' field in your JSON response "
        "containing a list of tool names (from the list above) that would be useful for this task. "
        "Only suggest tools that are directly relevant. Return an empty list if no tools apply."
    )


def intent_model_candidates(
    preferred: Optional[str],
    last_resort: Optional[str],
    fallbacks: Sequence[str],
) -> List[str]:
    """Ordered intent models: the preferred model first, then the fast
    fallback chain, then an optional last-resort model appended at the very
    end — deduped, order preserved. detect_intent walks this list so a single
    gated/erroring endpoint can't drop intent to the deterministic semantic
    fallback. The last-resort slot lets the dispatcher run intent on the fast
    chain by default while still falling back to the user's selected crew
    model on a workspace where none of the fast models are enabled.

    ``fallbacks`` is passed in by the caller, which reads its own module's chain at
    call time, so the chain stays overridable where it has always been overridable.
    """
    ordered: List[str] = []
    for m in [preferred, *fallbacks, last_resort]:
        if m and m not in ordered:
            ordered.append(m)
    return ordered


def intent_messages(
    system_prompt: str,
    message: str,
    available_tools: Optional[Sequence[Mapping[str, str]]],
) -> List[Dict[str, str]]:
    """The system + user messages the intent model is asked with."""
    enhanced_user_message = f"""Message: {message}

Please analyze this message and provide your intent classification."""
    if available_tools:
        enhanced_user_message += build_tool_catalog(available_tools)
    return [
        {"role": "system", "content": system_prompt},
        {"role": "user", "content": enhanced_user_message},
    ]


def intent_cache_keys(
    message: str,
    model: str,
    available_tools: Optional[Sequence[Mapping[str, str]]],
    group_context: Optional[GroupContext],
) -> Tuple[str, str]:
    """``(group_id, cache_key)`` for the intent cache. The key is group-scoped."""
    group_id = (
        getattr(group_context, "primary_group_id", None) if group_context else None
    ) or "__default__"
    tools_hash = ""
    if available_tools:
        tool_titles = ",".join(sorted(t["title"] for t in available_tools))
        tools_hash = hashlib.md5(
            tool_titles.encode(), usedforsecurity=False
        ).hexdigest()[:8]
    cache_material = f"{message.strip().lower()}:{model}:{tools_hash}".encode()
    cache_key = hashlib.md5(cache_material, usedforsecurity=False).hexdigest()
    return group_id, cache_key


#: Confidence reported when the answer came from the deterministic fallback.
FALLBACK_CONFIDENCE = 0.5


def fallback_intent(
    message: str,
    chat_mode: bool,
    attempted: int,
    semantic_analysis: SemanticAnalysis,
) -> Dict[str, object]:
    """The deterministic answer when no intent model produced a usable result."""
    # Distinguish "every circuit breaker was open" (no LLM was called) from
    # "all attempts failed".
    forced = None if chat_mode else explicit_creation_intent(message)
    if not attempted:
        logger.warning("All intent models have open circuit breakers; failing fast.")
        source = "circuit_breaker_fallback"
    elif forced:
        source = "explicit_override"
    else:
        source = "semantic_fallback"
    return {
        "intent": forced or "generate_crew",
        "confidence": 0.95 if forced else FALLBACK_CONFIDENCE,
        "extracted_info": {"semantic_analysis": semantic_analysis},
        "suggested_prompt": message,
        "source": source,
        # No LLM produced this answer — carry that through so the log
        # can't attribute the result to a model that never responded.
        "model": None,
        "suggested_tools": [],
    }


def answer_from_conversation(request: DispatcherRequest) -> None:
    """Mark this turn as answered from what is already on screen.

    A light agent whatever the answer-mode pill says (that pill is greyed
    out here, and a stored 'deep' would build a reasoning crew to restate a
    table). Grounded on the transcript, not sent to research the question
    again — the run's task says so. And memory recall stays inside this
    session: the shared pool matches a short generic question badly and is
    the one mechanism that could drag another subject into an answer about
    what is on screen. Memory itself stays ON, so what is said in these
    turns is still remembered.
    """
    request.chat_mode_type = "chat"
    request.answer_from_conversation = True
    request.memory_workspace_scope = False


def is_known_intent(value: object) -> bool:
    """Whether ``value`` names an intent the dispatcher can route."""
    return isinstance(value, str) and value in {member.value for member in IntentType}


def prefer_existing_result(message: str) -> Dict[str, object]:
    """ "Use existing" settles classification: only WHICH capability is left open."""
    return {
        "intent": IntentType.CATALOG_ROUTE.value,
        "confidence": 1.0,
        "extracted_info": {},
        "suggested_prompt": message,
        "source": "prefer_existing",
        "suggested_tools": [],
    }


def chat_mode_result(message: str) -> Dict[str, object]:
    """ChatMode only builds crews, so the classification round-trip is skipped."""
    return {
        "intent": "generate_crew",
        "confidence": 1.0,
        "extracted_info": {"semantic_analysis": analyze_message_semantics(message)},
        "suggested_prompt": message,
        "source": "chat_mode_fast_path",
        "suggested_tools": [],
    }


def clamped_confidence(raw: object) -> float:
    """Clamp an LLM confidence into [0.0, 1.0]; an unreadable value becomes 0.5."""
    value: Optional[float] = None
    if isinstance(raw, (int, float, str)):
        try:
            value = float(raw)
        except ValueError:
            value = None
    if value is None:
        logger.warning("Invalid confidence value: %s, defaulting to 0.5", raw)
        return 0.5
    clamped = max(0.0, min(1.0, value))
    if value != clamped:
        logger.warning("Clamped confidence from %s to %s", value, clamped)
    return clamped
