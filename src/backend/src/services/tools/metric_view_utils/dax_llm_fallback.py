"""LLM-powered fallback for DAX expressions that regex patterns can't translate.

Opt-in module: only invoked when `use_llm_fallback=True` in pipeline config.
Uses direct HTTP to Databricks serving endpoints (same pattern as mquery/llm_converter.py).
Fail-open: LLM errors never block measures — they stay untranslatable.
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
from collections import OrderedDict
from collections.abc import Mapping
from functools import partial
from typing import Callable

from src.services.settings.engine_settings import setting as engine_setting

from .approximations import APPROXIMATING
from .data_classes import TranslationResult
from .dax_llm_prompts import _BATCH_OUTPUT_CONTRACT as _BATCH_OUTPUT_CONTRACT
from .dax_llm_prompts import _FALLBACK_INSTRUCTIONS as _FALLBACK_INSTRUCTIONS
from .dax_llm_prompts import _OUTPUT_CONTRACT as _OUTPUT_CONTRACT
from .dax_llm_prompts import _SKILL_CORPUS as _SKILL_CORPUS
from .dax_llm_prompts import _SKILL_FILES as _SKILL_FILES
from .dax_llm_prompts import _SKILLS_DIR as _SKILLS_DIR
from .dax_llm_prompts import _SQL_RULES as _SQL_RULES
from .dax_llm_prompts import _SYSTEM_PROMPT as _SYSTEM_PROMPT
from .dax_llm_prompts import _SYSTEM_PROMPT_BATCH as _SYSTEM_PROMPT_BATCH
from .dax_llm_prompts import _load_skill_corpus as _load_skill_corpus
from .context_removal import answer_keeps_removed, whole_dax_removal
from .dax_llm_prompt_builders import (  # noqa: F401 - names the tests and callers import here
    _build_batch_user_prompt,
    _build_user_prompt,
    _domain_context_block,
    _rule_rejection_line,
    _time_intel_directive,
)
from .function_ref_retriever import render_function_refs
from .llm_answer_checks import (
    KnownNames,
    constant_violation,
    identifier_violation,
    other_fact_violation,
    referenced_filter_violation,
)
from .llm_reference_check import column_violation, reference_violation
from .sql_division import with_divide_alternate
from .sql_measure_sanitizer import rejection_reason
from .what_if_parameter_route import sentinel_violation, tokens_to_sentinels

logger = logging.getLogger(__name__)

_RUN_CACHE_MAX = 128


def _content_hash(text: str) -> str:
    """SHA-256 hash for cache key."""
    return hashlib.sha256(text.encode()).hexdigest()[:16]


def _parse_response(response_text: str) -> dict:
    """Parse and validate LLM response JSON."""
    try:
        # Strip markdown code blocks if present
        text = response_text.strip()
        if text.startswith("```json"):
            text = text.split("```json")[1].split("```")[0].strip()
        elif text.startswith("```"):
            text = text.split("```")[1].split("```")[0].strip()
        parsed = json.loads(text)
    except (json.JSONDecodeError, IndexError):
        return {"success": False, "error": "Failed to parse LLM response"}
    # One measure was asked for: an array of one object is that object. Anything else
    # that is not an object is no answer (it used to raise and end the table's LLM step).
    if isinstance(parsed, list) and len(parsed) == 1:
        parsed = parsed[0]
    if not isinstance(parsed, dict):
        return {"success": False, "error": "Failed to parse LLM response"}
    return parsed


def _strip_code_fences(text: str) -> str:
    """Strip a leading ```json / ``` markdown code fence if present."""
    text = text.strip()
    if text.startswith("```json"):
        return text.split("```json")[1].split("```")[0].strip()
    if text.startswith("```"):
        return text.split("```")[1].split("```")[0].strip()
    return text


# Genuine display-only PBI artifacts (FORMAT/Color/ISBLANK guards, empty DAX, BLANK
# placeholders) have no business logic to translate; they would only waste LLM tokens.
#
# NOTE: SELECTEDVALUE / SELECTEDVALUE+SWITCH are deliberately NOT here. They are real,
# parameterized business measures that the skill corpus was vendored to handle; if the LLM
# cannot express one it returns success=false and the measure stays a TODO.
_ARTIFACT_KEYWORDS = (
    "FORMAT",
    "Color",
    "ISBLANK+BLANK",
    "DAX expression not available",
    "ISFILTERED",
    "BLANK() placeholder",
)


def _parse_batch_response(response_text: str) -> list[dict] | None:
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


def _validate_sql(sql_expr: str) -> bool:
    """Check that the LLM output doesn't contain DAX-only constructs."""
    _DAX_ONLY = re.compile(
        r"\b(SELECTEDVALUE|ISFILTERED|HASONEVALUE|CONTAINSSTRING|"
        r"SWITCH\s*\(|ALLSELECTED|USERELATIONSHIP|EARLIER|"
        r"FIRSTDATE|LASTDATE|VALUES\s*\(|SUMMARIZE\s*\()\b",
        re.IGNORECASE,
    )
    return not _DAX_ONLY.search(sql_expr)


def _llm_declined_reason(dax_class: str | None, detail: str) -> str:
    """Human-readable terminal skip_reason for a measure the LLM declined.

    Names the LLM as the decider and why, so a reviewer can tell "the LLM judged
    this unsupported" apart from "nobody has looked at it yet".
    """
    label = {
        "unsupported": "no UC metric-view equivalent",
        "display_layer": "display/formatting only — not a data measure",
        "out_of_scope": "out of scope for a metric view",
        "architecture_change": "needs a source-model change (not expressible as-is)",
        "composed": "depends on other measures that must be defined first",
    }.get((dax_class or "").strip(), "")
    detail = (detail or "").strip().rstrip(".")
    parts = [p for p in (label, detail) if p]
    suffix = f" — {'; '.join(parts)}" if parts else ""
    cls = f" [{dax_class}]" if dax_class else ""
    return f"LLM declined{cls}{suffix}"


def _apply_parsed(
    measure: TranslationResult,
    parsed: dict,
    usage: dict | None = None,
    original_to_snake: Mapping[str, str] | None = None,
    view_columns: frozenset[str] | None = None,
    measure_dax: Mapping[str, str] | None = None,
    known_names: KnownNames | None = None,
    allselected_as_all: bool = False,
) -> None:
    """Apply a parsed LLM result dict to a measure in place (success or decline).

    Shared by the batch path so results are interpreted the same way the
    single-measure ``translate_with_llm`` interprets them. On success the measure
    is marked translatable; on decline (or SQL that still contains DAX-only
    constructs) the measure is left untranslated (fail-open) with a terminal
    ``skip_reason``.
    """
    if parsed.get("success") and parsed.get("sql_expr"):
        # The model reads and writes a what-if parameter by name; the pipeline's form is
        # the sentinel (what_if_parameter_route).
        sql_expr = tokens_to_sentinels(parsed["sql_expr"])
        # Validate: no DAX-only constructs leaked into the output.
        if not _validate_sql(sql_expr):
            logger.warning(
                f"[DAX_LLM] LLM output contains DAX constructs for {measure.original_name}"
            )
            measure.skip_reason = "LLM translation rejected: DAX left in the SQL"
            return
        # DIVIDE(a, b, alt) answered as a / NULLIF(b, 0): the alternate is put back the way
        # the rules write it where that is safe; otherwise rejection_reason refuses it.
        sql_expr, _ = with_divide_alternate(measure.dax_expression, sql_expr)
        # The guards every translation passes (sql_measure_sanitizer): DAX left in the SQL,
        # malformed SQL, a component of the DAX the SQL dropped. The pipeline runs them on
        # the finished view as well; here the measure keeps the reason and no other measure
        # is resolved against it.
        # A MEASURE() of a measure the DAX does not read: the LLM resolved a reference to a
        # sibling measure. Not translated, with the reason (llm_reference_check).
        # A DAX column the view has, read as a sibling column instead (column_violation).
        # A whole-measure ALL / REMOVEFILTERS is judged as a rule's is: the SQL is the measure
        # without the removed filter, and the view places the window over the removed
        # dimension (context_removal.apply_windows reads measure.removed_context).
        # With approximations on, an ALLSELECTED is read as ALL, as a rule reads it; the
        # marked target labels the measure when its window is placed (context_removal).
        removed = whole_dax_removal(measure.dax_expression, allselected_as_all)
        violation = rejection_reason(
            measure.dax_expression, sql_expr, removal_windowed=bool(removed),
            approximated=bool(parsed.get(APPROXIMATING)),
        )
        if removed and violation is None:
            violation = answer_keeps_removed(removed, sql_expr)
        if view_columns and violation is None:
            violation = column_violation(
                measure.dax_expression or "", sql_expr, view_columns
            )
        if original_to_snake is not None and violation is None:
            violation = reference_violation(
                measure.dax_expression or "", sql_expr, original_to_snake, measure_dax
            )
        # A number for a DAX that is not one, a what-if parameter computed into a number, and
        # a name that is no column, dimension or measure of the view (llm_answer_checks).
        if violation is None:
            violation = (
                constant_violation(measure.dax_expression or "", sql_expr)
                or sentinel_violation(measure.dax_expression, sql_expr)
                or identifier_violation(
                    measure.dax_expression or "", sql_expr, known_names
                )
                # A referenced measure's own filter dropped (CALCULATE([M], ...)).
                or referenced_filter_violation(
                    measure.dax_expression or "",
                    sql_expr,
                    known_names,
                    original_to_snake,
                )
                # An approximation leaves another fact's part out only by saying so; an exact
                # answer for a measure homed here over several facts never can.
                or (
                    (
                        parsed.get(APPROXIMATING)
                        or measure.original_name in getattr(known_names, "homed", ())
                    )
                    and other_fact_violation(
                        measure.dax_expression or "", known_names,
                        str(parsed.get("approximation") or ""),
                    )
                )
                or None
            )
        if violation:
            logger.warning(
                "[DAX_LLM] rejected translation of %s: %s",
                measure.original_name,
                violation,
            )
            measure.skip_reason = f"LLM translation rejected: {violation}"
            return
        measure.sql_expr = sql_expr
        measure.removed_context = removed
        measure.is_translatable = True
        measure.confidence = parsed.get("confidence", "medium")
        measure.category = "llm_translated"
        # dax_class = translation provenance/quality (7-cat); NOT emission routing.
        measure.dax_class = parsed.get("dax_class")
        measure.explanation = parsed.get("explanation")
        measure.skip_reason = ""
        usage = usage or {}
        tokens = usage.get("total_tokens", 0)
        cache_read = usage.get("cache_read_input_tokens", 0)
        logger.info(
            f"[DAX_LLM] Translated {measure.original_name} → {sql_expr[:80]}... "
            f"(confidence={measure.confidence}, dax_class={measure.dax_class}, "
            f"tokens={tokens}, cache_read={cache_read})"
        )
    else:
        # Even on non-success, record the classification for reporting/telemetry.
        measure.dax_class = parsed.get("dax_class") or measure.dax_class
        measure.explanation = parsed.get("explanation") or measure.explanation
        reason = parsed.get(
            "error", parsed.get("explanation", "LLM could not translate")
        )
        measure.skip_reason = _llm_declined_reason(measure.dax_class, reason)
        logger.info(
            f"[DAX_LLM] Could not translate {measure.original_name} (dax_class={measure.dax_class}): {reason}"
        )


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


async def _call_llm(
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
            temperature=0.1,
            max_tokens=max_tokens,
            extra_headers=headers,
        )
        return {"content": result.get("content"), "usage": result.get("usage", {})}
    except Exception as e:
        logger.warning(
            f"[DAX_LLM] cache-aware call failed ({e}); falling back to plain completion"
        )
        try:
            content = await LLMManager.completion(
                messages=[
                    {"role": "system", "content": system_prompt},
                    {"role": "user", "content": prompt},
                ],
                model=model,
                temperature=0.1,
                max_tokens=max_tokens,
                extra_headers=headers,
            )
            return {"content": content, "usage": {}}
        except Exception as e2:
            logger.warning(f"[DAX_LLM] API call failed: {e2}")
            return {"content": None, "error": str(e2)}


async def translate_with_llm(
    measure: TranslationResult,
    table_key: str,
    base_names: set[str],
    original_to_snake: dict[str, str],
    model: str = "databricks-claude-sonnet-4-5",
    cache: OrderedDict | None = None,
    table_context: str = "",
    domain_context: str = "",
    time_intel_enabled: bool = False,
    view_columns: frozenset[str] | None = None,
    measure_dax: Mapping[str, str] | None = None,
    known_names: KnownNames | None = None,
) -> TranslationResult:
    """Attempt LLM translation of a single untranslatable measure.

    Returns the measure with updated sql_expr/is_translatable if successful,
    or unchanged if LLM fails (fail-open).

    Args:
        cache: Run-scoped cache to prevent cross-tenant leakage.
               Falls back to a local (non-shared) OrderedDict if not provided.
        table_context: Pre-formatted fact-table schema/join context for this
               measure's table (goes in the user prompt, not the cached prefix).
    """
    _cache = cache if cache is not None else OrderedDict()
    apply = partial(
        _apply_parsed,
        original_to_snake=original_to_snake,
        view_columns=view_columns,
        measure_dax=measure_dax,
        known_names=known_names,
    )

    # Cache key includes table_context: identical DAX on different tables (with
    # different source columns/joins) must translate independently.
    cache_key = _content_hash(measure.dax_expression + "\x00" + table_context)
    if cache_key in _cache:
        _cache.move_to_end(cache_key)
        apply(measure, _cache[cache_key])
        return measure

    # Build prompt
    user_prompt = _build_user_prompt(
        measure.original_name,
        measure.dax_expression,
        base_names,
        original_to_snake,
        table_context=table_context,
        domain_context=domain_context,
        time_intel_enabled=time_intel_enabled,
        rejection_line=_rule_rejection_line(measure),
    )

    # Inject a deep, UCMV-legal reference for the long-tail DAX functions THIS
    # measure uses (statistical aggregates, PATH, financial closed-forms, arg-order
    # traps…) — skipping functions the always-on corpus already teaches deeply.
    # Fail-open '' for simple measures, so it costs nothing on the common path.
    _fref = render_function_refs([measure.dax_expression])
    if _fref:
        user_prompt = f"{user_prompt}\n{_fref}"

    # Call LLM
    response = await _call_llm(user_prompt, _SYSTEM_PROMPT, model)

    if not response.get("content"):
        logger.warning(
            f"[DAX_LLM] No response for {measure.original_name}: {response.get('error')}"
        )
        return measure

    # Parse response
    parsed = _parse_response(response["content"])

    # Cache result (run-scoped)
    if len(_cache) >= _RUN_CACHE_MAX:
        _cache.popitem(last=False)
    _cache[cache_key] = parsed

    # One interpretation of an answer for the batch and the single-measure path: the
    # same guards, the same reasons.
    apply(measure, parsed, response.get("usage", {}) or {})
    return measure


_UNQUALIFIED_REF = re.compile(r"(?<![\w'\]\)])\[([^\]]+)\]")


def _reads_any(dax: str | None, names_lower: set[str]) -> bool:
    """Whether the DAX reads a measure of ``names_lower`` by its unqualified ``[Name]``."""
    return any(
        ref.strip().lower() in names_lower for ref in _UNQUALIFIED_REF.findall(dax or "")
    )


# Max concurrent LLM translations per chunk. Bounded so we get a large
# wall-clock speedup vs. the old one-at-a-time loop without hammering the
# serving endpoint into rate limits. Measures WITHIN a chunk run in parallel
# (so they can't see each other's freshly-translated MEASURE() refs), but
# base_names/original_to_snake are updated BETWEEN chunks so a later chunk still
# resolves references to measures translated in an earlier chunk — preserving
# most of the cross-measure reference benefit of the old sequential order.
_DAX_LLM_CONCURRENCY = 6


# Number of measures translated per LLM call. The skill-corpus system prefix
# (~14k tokens) and the shared fact-table context are sent ONCE per call, so a
# batch of N amortises them across N measures instead of paying them per measure
# — the single biggest lever on the workspace tokens-per-minute rate limit, since
# Databricks silently drops Anthropic prompt caching (every call is cache_read=0).
# Tunable in Tools → Advanced without a redeploy. Keep modest so one call's
# input+output stays well within context/output limits.
def _dax_llm_batch_size() -> int:
    return int(engine_setting("dax_llm_batch_size"))


async def _retry_declined_readers(
    candidates: list[TranslationResult],
    newly_translated: set[str],
    base_names: set[str],
    original_to_snake: dict[str, str],
    table_key: str,
    model: str,
    table_context: str,
    feedback: dict | None,
    domain_context: str,
    time_intel_enabled: bool,
    view_columns: frozenset[str] | None,
    measure_dax: Mapping[str, str] | None,
    known_names: KnownNames | None = None,
) -> None:
    """One more offer to each declined measure that reads a measure translated in this call."""
    retry = [
        m
        for m in candidates
        if not m.is_translatable and _reads_any(m.dax_expression, newly_translated)
    ]
    if not retry:
        return
    logger.info(
        "[DAX_LLM] %d declined measure(s) read a measure translated in the same batch in %s; "
        "retrying them once",
        len(retry),
        table_key,
    )
    await translate_batch_with_llm(
        retry,
        table_key,
        base_names,
        original_to_snake,
        model=model,
        topo_priority=None,
        table_context=table_context,
        feedback=feedback,
        domain_context=domain_context,
        time_intel_enabled=time_intel_enabled,
        view_columns=view_columns,
        measure_dax=measure_dax,
        known_names=known_names,
        _retry_round=False,
    )


async def _retry_and_approximate(
    measures: list[TranslationResult],
    candidates: list[TranslationResult],
    newly_translated: set[str],
    base_names: set[str],
    original_to_snake: dict[str, str],
    table_key: str,
    model: str,
    table_context: str,
    feedback: dict | None,
    domain_context: str,
    time_intel_enabled: bool,
    view_columns: frozenset[str] | None,
    measure_dax: Mapping[str, str] | None,
    known_names: KnownNames | None,
    approximate: bool | str,
    apply: Callable[..., None],
    batch_size: int,
) -> None:
    """After the exact batches: the declined readers of a measure translated in the same call get
    one more offer; then, with ``approximate`` (option ``approximations: label``), the declined
    measures get the approximation round (``dax_llm_approximation.approximation_rounds``),
    dependencies first: a declined measure that reads one just approximated gets one more exact
    offer (its label is inherited later, ``approximations.inherit``)."""
    context = (
        table_key, model, table_context, feedback, domain_context,
        time_intel_enabled, view_columns, measure_dax, known_names,
    )
    await _retry_declined_readers(
        candidates, newly_translated, base_names, original_to_snake, *context
    )
    if not approximate:
        return
    from .dax_llm_approximation import approximation_rounds

    async def retry_readers(placed: set[str]) -> None:
        await _retry_declined_readers(
            candidates, placed, base_names, original_to_snake, *context
        )

    await approximation_rounds(
        measures, base_names=base_names, original_to_snake=original_to_snake,
        measure_dax=measure_dax, retry_readers=retry_readers, table_key=table_key,
        model=model, table_context=table_context, domain_context=domain_context,
        time_intel_enabled=time_intel_enabled, apply=apply, batch_size=batch_size,
        scope=approximate if isinstance(approximate, str) else "",
    )


async def translate_batch_with_llm(
    measures: list[TranslationResult],
    table_key: str,
    base_names: set[str],
    original_to_snake: dict[str, str],
    model: str = "databricks-claude-sonnet-4-5",
    topo_priority: dict[str, int] | None = None,
    table_context: str = "",
    feedback: dict | None = None,
    domain_context: str = "",
    time_intel_enabled: bool = False,
    view_columns: frozenset[str] | None = None,
    measure_dax: Mapping[str, str] | None = None,
    known_names: KnownNames | None = None,
    _retry_round: bool = True,
    approximate: bool | str = False,  # "" off, else the round's scope (True: the default)
) -> list[TranslationResult]:
    """Attempt LLM translation of a batch of untranslatable measures.

    Processes in bounded-concurrency chunks (``_DAX_LLM_CONCURRENCY`` at a time)
    to cut wall-clock time for large models — the old fully-sequential loop could
    exceed the flow's crew timeout on models with hundreds of measures.
    Only attempts measures that aren't PBI artifacts. Authentication is handled
    internally by LLMManager (opt-in via use_llm_fallback upstream).

    ``topo_priority`` (optional): map of ``original_name -> topological rank``
    (dependencies first). When provided, candidates are sorted by it before
    chunking so a dependent measure lands in a LATER chunk than the measure it
    references — the earlier chunk's translation is merged into ``base_names``
    before the dependent runs, so its ``MEASURE()`` ref resolves. Without this,
    a parent+child in the SAME chunk (likely under llm_first, where most measures
    take this path) can't see each other's fresh translations.

    Returns the same list with updated measures where LLM succeeded.
    """
    import asyncio

    candidates = [
        m
        for m in measures
        if not any(kw in m.skip_reason for kw in _ARTIFACT_KEYWORDS)
        and m.dax_expression.strip() not in ("", "Not available")
    ]

    if not candidates and not approximate:
        return measures

    # Order dependents after their dependencies so cross-chunk MEASURE() refs
    # resolve (Step 3.9). Stable sort keeps input order for equal ranks.
    if topo_priority:
        candidates.sort(key=lambda m: topo_priority.get(m.original_name, 0))

    batch_size = _dax_llm_batch_size()
    logger.info(
        f"[DAX_LLM] Attempting LLM fallback for {len(candidates)} measures in "
        f"{table_key} (batch_size={batch_size})"
    )

    # Run-scoped cache — prevents cross-tenant leakage between pipeline runs and
    # lets identical DAX (same table_context) reuse an earlier result in this run.
    run_cache: OrderedDict[str, dict] = OrderedDict()
    apply = partial(
        _apply_parsed,
        original_to_snake=original_to_snake,
        view_columns=view_columns,
        measure_dax=measure_dax,
        known_names=known_names,
        allselected_as_all=bool(approximate),
    )

    def _ck(m: TranslationResult) -> str:
        return _content_hash(m.dax_expression + "\x00" + table_context)

    translated_count = 0
    newly_translated: set[str] = set()  # lower-case names translated in this call
    # Process in BATCHES: one LLM call per batch translates all its measures, so
    # the ~14k-token skill corpus + shared fact-table context are paid ONCE per
    # batch instead of per measure (~batch_size× fewer input tokens — what was
    # blowing the workspace tokens-per-minute limit). Batches run sequentially:
    # dependencies are ordered into earlier batches (topo_priority) and each
    # batch's successes merge into base_names before the next, so cross-measure
    # MEASURE() references still resolve, and the per-minute token burst stays low.
    for start in range(0, len(candidates), batch_size):
        batch = candidates[start : start + batch_size]
        snap_names = set(base_names)

        # Apply run-cache hits first; only the rest need an LLM call.
        need_llm: list[TranslationResult] = []
        for m in batch:
            cached = run_cache.get(_ck(m))
            if cached is not None:
                apply(m, cached)
            else:
                need_llm.append(m)

        if need_llm:
            prompt = _build_batch_user_prompt(
                need_llm,
                snap_names,
                table_context,
                feedback,
                domain_context,
                time_intel_enabled,
            )
            # Budget output for the whole batch (each measure ~a few hundred tokens).
            batch_max_tokens = min(len(need_llm) * 400 + 800, 16000)
            response = await _call_llm(
                prompt, _SYSTEM_PROMPT_BATCH, model, max_tokens=batch_max_tokens
            )
            parsed_list = _parse_batch_response(response.get("content") or "")

            if parsed_list is None:
                # Whole batch unparseable → per-measure fallback so one malformed
                # response never loses a whole batch of measures.
                logger.warning(
                    f"[DAX_LLM] batch response unparseable for {table_key}; "
                    f"falling back to per-measure for {len(need_llm)} measure(s)"
                )
                await asyncio.gather(
                    *(
                        translate_with_llm(
                            m,
                            table_key,
                            snap_names,
                            dict(original_to_snake),
                            model=model,
                            cache=run_cache,
                            table_context=table_context,
                            domain_context=domain_context,
                            time_intel_enabled=time_intel_enabled,
                            view_columns=view_columns,
                            measure_dax=measure_dax,
                            known_names=known_names,
                        )
                        for m in need_llm
                    )
                )
            else:
                by_name = {}
                for item in parsed_list:
                    nm = str(item.get("measure_name", "")).strip().lower()
                    if nm:
                        by_name[nm] = item
                missing: list[TranslationResult] = []
                for m in need_llm:
                    found = by_name.get(m.original_name.strip().lower())
                    if found is None:
                        missing.append(m)
                        continue
                    if len(run_cache) >= _RUN_CACHE_MAX:
                        run_cache.popitem(last=False)
                    run_cache[_ck(m)] = found
                    apply(m, found, response.get("usage", {}) or {})
                # Any measure the model dropped from the array → per-measure retry.
                if missing:
                    logger.warning(
                        f"[DAX_LLM] {len(missing)} measure(s) missing from batch "
                        f"response in {table_key}; per-measure fallback"
                    )
                    await asyncio.gather(
                        *(
                            translate_with_llm(
                                m,
                                table_key,
                                snap_names,
                                dict(original_to_snake),
                                model=model,
                                cache=run_cache,
                                table_context=table_context,
                                domain_context=domain_context,
                                time_intel_enabled=time_intel_enabled,
                                view_columns=view_columns,
                                measure_dax=measure_dax,
                                known_names=known_names,
                            )
                            for m in missing
                        )
                    )

        # Merge this batch's successes into the shared context for later batches.
        for m in batch:
            if m.is_translatable:
                translated_count += 1
                newly_translated.add(m.original_name.strip().lower())
                base_names.add(m.measure_name)
                original_to_snake[m.original_name] = m.measure_name

    logger.info(
        f"[DAX_LLM] {translated_count}/{len(candidates)} measures translated via LLM for {table_key}"
    )
    # A measure declined while the measure it reads was still untranslated, in the same batch,
    # is offered once more now that the batch's translations are in base_names.
    if _retry_round:
        await _retry_and_approximate(
            measures, candidates, newly_translated, base_names, original_to_snake,
            table_key, model, table_context, feedback, domain_context,
            time_intel_enabled, view_columns, measure_dax, known_names,
            approximate, apply, batch_size,
        )
    return measures
