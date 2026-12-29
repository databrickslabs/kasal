"""What a model's intent classification becomes before anyone routes on it.

The intent model answers with a JSON object that may miss fields, invent an
intent name, overstate its confidence or suggest tools nobody offered. These
fill, clamp and validate it in place, and then apply the per-surface rule
(``intent_rules.resolve_surface_intent``) — to a fresh answer and, again, to a
cached one, since a result cached before a guardrail existed must not keep
misrouting.
"""

import logging
from typing import Dict, List, Optional

from .intent_rules import (
    SemanticAnalysis,
    clamped_confidence,
    is_known_intent,
    resolve_surface_intent,
)

logger = logging.getLogger(__name__)

#: The least confidence an intent forced by the per-surface rule is reported with.
_OVERRIDE_CONFIDENCE = 0.95


def _overridden_confidence(value: object) -> float:
    """An overridden intent's confidence: the model's own, raised to the floor."""
    if isinstance(value, (int, float, str)) and value:
        return max(float(value), _OVERRIDE_CONFIDENCE)
    return _OVERRIDE_CONFIDENCE


def _intent_of(result: Dict[str, object]) -> Optional[str]:
    """The intent a result names, when it names one."""
    intent = result.get("intent")
    return intent if isinstance(intent, str) else None


def cached_intent(
    message: str, cached: Dict[str, object], chat_mode: bool, model: str
) -> Dict[str, object]:
    """A cached classification, with the per-surface rule applied again.

    A result cached before this guardrail existed (or from a weak model) must
    not keep misrouting, and ChatMode hits still collapse task/agent to crew.
    """
    logger.info("Intent cache hit for model %s", model)
    cached["source"] = "cache"
    new_intent, reason = resolve_surface_intent(message, _intent_of(cached), chat_mode)
    if reason:
        logger.info("Intent override (cache): %s -> '%s'.", reason, new_intent)
        cached["intent"] = new_intent
        cached["confidence"] = _overridden_confidence(cached.get("confidence"))
        cached["source"] = "cache+surface_override"
    return cached


def _fill_and_clamp(
    result: Dict[str, object], message: str, semantic_analysis: SemanticAnalysis
) -> Dict[str, object]:
    """Give the result every field routing reads; returns its ``extracted_info``."""
    if "intent" not in result:
        result["intent"] = semantic_analysis["suggested_intent"]
    elif result["intent"] is not None and not is_known_intent(result["intent"]):
        # A name the router cannot dispatch would fail when the response is built.
        logger.warning(
            "Intent model returned unknown intent %r; using the semantic suggestion",
            result["intent"],
        )
        result["intent"] = semantic_analysis["suggested_intent"]
    if "confidence" not in result:
        result["confidence"] = 0.5
    else:
        # LLMs sometimes return values > 1.0 (e.g., 1.2 for 120%)
        result["confidence"] = clamped_confidence(result["confidence"])
    # A model may send null here; the enrichment below needs a dict to write into.
    extracted = result.get("extracted_info")
    if not isinstance(extracted, dict):
        extracted = {}
        result["extracted_info"] = extracted
    if "suggested_prompt" not in result:
        result["suggested_prompt"] = message
    return extracted


def _offered_tools(
    raw_tools: object, available_tools: Optional[List[Dict[str, str]]]
) -> List[object]:
    """Only the suggested tools that were actually offered."""
    if not (available_tools and isinstance(raw_tools, list)):
        return []
    valid_titles = {t["title"] for t in available_tools}
    return [t for t in raw_tools if t in valid_titles]


def normalize_llm_result(
    result: Dict[str, object],
    message: str,
    semantic_analysis: SemanticAnalysis,
    available_tools: Optional[List[Dict[str, str]]],
    chat_mode: bool,
) -> None:
    """Fill, clamp and validate what the LLM returned, in place."""
    extracted = _fill_and_clamp(result, message, semantic_analysis)
    result["suggested_tools"] = _offered_tools(
        result.get("suggested_tools", []), available_tools
    )
    # Enhance extracted_info with semantic analysis (factual only)
    extracted["semantic_analysis"] = semantic_analysis

    # Per-surface guardrail (keeps the LLM's extracted_info/suggested_prompt).
    new_intent, reason = resolve_surface_intent(message, _intent_of(result), chat_mode)
    if reason:
        logger.info(
            "Intent override: LLM returned '%s', %s -> forcing '%s'.",
            result.get("intent"),
            reason,
            new_intent,
        )
        result["intent"] = new_intent
        result["confidence"] = _overridden_confidence(result.get("confidence"))
        result["source"] = "llm+surface_override"
    else:
        result["source"] = "llm"
