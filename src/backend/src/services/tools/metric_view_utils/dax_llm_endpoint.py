"""The LLM endpoint call of the DAX translation fallback, and its batch-answer parser.

Leaf of the ``dax_llm_*`` family: ``dax_llm_fallback`` (the single-measure path and the batch
entry), ``dax_llm_approximation`` and ``dax_llm_batch_round`` all reach the model through
here, so none of them imports another. They did, in both directions, which kept the three
modules in one import cycle.
"""

from __future__ import annotations

import json
import logging

from .dax_llm_prompts import _SKILL_CORPUS

logger = logging.getLogger(__name__)

#: Greedy decoding: the same prompt gives the same answer, so a run-to-run difference is the
#: input's, not the sampler's (the repeat-run gate, tests/benchmark/llm_repeat.py).
_TRANSLATION_TEMPERATURE = 0.0


def _strip_code_fences(text: str) -> str:
    """Strip a leading ```json / ``` markdown code fence if present."""
    text = text.strip()
    if text.startswith("```json"):
        return text.split("```json")[1].split("```")[0].strip()
    if text.startswith("```"):
        return text.split("```")[1].split("```")[0].strip()
    return text


def parse_batch_response(response_text: str) -> list[dict] | None:
    """Parse a batch response into a list of per-measure result dicts.

    Accepts a bare JSON array, a ``{"measures": [...]}`` wrapper, or an object
    keyed by measure name. Returns ``None`` if nothing usable parses, which the
    caller treats as a signal to fall back to per-measure translation.
    """
    try:
        data = json.loads(_strip_code_fences(response_text))
    except (json.JSONDecodeError, IndexError):
        return None
    if isinstance(data, list):
        return [d for d in data if isinstance(d, dict)]
    if isinstance(data, dict):
        if isinstance(data.get("measures"), list):
            return [d for d in data["measures"] if isinstance(d, dict)]
        # Object keyed by measure name → normalise to a list.
        out = []
        for key, val in data.items():
            if isinstance(val, dict):
                val.setdefault("measure_name", key)
                out.append(val)
        return out or None
    return None


def _system_message(system_prompt: str) -> dict:
    """Build the system message.

    When the (large, stable) skill corpus is loaded, send the system prompt as a
    structured content block marked ``cache_control: ephemeral`` so the Databricks
    serving endpoint caches the prefix — full price on the first measure, ~10% on
    every subsequent one. Without the corpus the prompt is small, so a plain
    string message is fine (below the 1024-token cache minimum anyway).
    """
    if _SKILL_CORPUS:
        return {
            "role": "system",
            "content": [
                {
                    "type": "text",
                    "text": system_prompt,
                    "cache_control": {"type": "ephemeral"},
                }
            ],
        }
    return {"role": "system", "content": system_prompt}


async def call_llm(
    prompt: str,
    system_prompt: str,
    model: str,
    max_tokens: int = 2000,
) -> dict:
    """Call the LLM, preferring the cache-aware usage-returning path.

    Uses ``LLMManager.completion_with_usage`` so the skill-corpus system prefix
    can carry ``cache_control`` and the ``usage`` block is returned (cache hits
    observable). Falls back to plain ``completion()`` if the cached path errors,
    so a transport hiccup never blocks translation (fail-open).

    ``max_tokens`` is raised by the batch path, which asks the model to translate
    many measures in one response (see ``translate_batch_with_llm``).
    """
    from src.services.llm.manager import LLMManager
    from src.utils.telemetry import KasalProduct, get_user_agent_header

    messages = [_system_message(system_prompt), {"role": "user", "content": prompt}]
    headers = get_user_agent_header(KasalProduct.POWERBI)
    try:
        result = await LLMManager.completion_with_usage(
            messages=messages,
            model=model,
            temperature=_TRANSLATION_TEMPERATURE,
            max_tokens=max_tokens,
            extra_headers=headers,
        )
        return {"content": result.get("content"), "usage": result.get("usage", {})}
    except Exception as e:
        logger.warning(
            "[DAX_LLM] cache-aware call failed (%s); falling back to plain completion",
            e,
            exc_info=True,
        )
        try:
            content = await LLMManager.completion(
                messages=[
                    {"role": "system", "content": system_prompt},
                    {"role": "user", "content": prompt},
                ],
                model=model,
                temperature=_TRANSLATION_TEMPERATURE,
                max_tokens=max_tokens,
                extra_headers=headers,
            )
            return {"content": content, "usage": {}}
        except Exception as e2:
            logger.warning("[DAX_LLM] API call failed: %s", e2, exc_info=True)
            return {"content": None, "error": str(e2)}
