"""User-prompt builders of the DAX-to-SQL LLM fallback: the per-measure and the batch prompt,
with the fact-table context, the domain context, the time-intelligence gate and the window
rules. Pure string construction; ``dax_llm_fallback`` re-exports the names."""

from __future__ import annotations

from collections.abc import Mapping

from .data_classes import TranslationResult
from .dax_llm_prompts import WINDOW_INSTRUCTIONS
from .function_ref_retriever import render_function_refs
from .sql_measure_sanitizer import rejected_because
from .what_if_parameter_route import TOKEN_RULE, has_sentinel, sentinels_to_tokens


def _domain_context_block(domain_context: str) -> str:
    """Render the optional customer-supplied domain-context block.

    Free text (vocabulary, business rules, fiscal-calendar quirks, cost-accounting
    terms). Goes in the VARIABLE user message like ``table_context``, so the
    cached skill-corpus prefix stays reusable. Empty string when none supplied.
    """
    if not domain_context:
        return ""
    return (
        "\n## Domain context (customer-supplied — authoritative business "
        f"semantics for this model)\n{domain_context}\n"
    )


def _time_intel_directive(enabled: bool) -> str:
    """Per-run time-intelligence gate.

    Time-intelligence (prior year/period, YTD/QTD) is expressible as a window
    function, but a window over the wrong period count is silently wrong — so we
    only let the model translate it when the reconciliation loop is ACTIVE to
    validate the numbers cell-by-cell. Off → decline it (an honest TODO beats an
    unvalidated prior-year figure).
    """
    if enabled:
        return (
            "\n## Time-intelligence: ENABLED this run (PBI reconciliation will "
            "validate the numbers)\nTranslate prior-year/period, YTD, QTD, MTD and "
            "SAMEPERIODLASTYEAR / DATEADD / PARALLELPERIOD / TOTALYTD via a WINDOW "
            "function over the period/fiscal column shown in the context (rule 5) — "
            "do NOT decline them.\n"
        )
    return (
        "\n## Time-intelligence: NOT validated this run\nIf a measure needs "
        "prior-year/period, YTD/QTD or period-shift semantics (SAMEPERIODLASTYEAR, "
        "DATEADD, PARALLELPERIOD, TOTALYTD, …), DECLINE it: success=false, "
        'dax_class="architecture_change". Do NOT emit unvalidated period math.\n'
    )


def _rule_rejection_line(measure: TranslationResult) -> str:
    """One prompt line for a measure whose rule-based SQL a guard rejected: what was wrong
    with it, so the answer does not repeat it. Empty for any other measure."""
    finding = rejected_because(measure.skip_reason)
    if not finding:
        return ""
    return (
        f"\n   A RULE-BASED TRANSLATION WAS REJECTED ({finding}): translate the whole "
        "DAX, leave no DAX function in the SQL, and decline (success=false) what a "
        "metric view cannot express."
    )


def _missing_block(untranslated_reads: list[str] | None) -> str:
    """The measures a prompt's DAX reads that have no translation (shared by both builders)."""
    if not untranslated_reads:
        return ""
    return (
        "\n## Measures these DAX read that have NO translation\n"
        + ", ".join(f"[{n}]" for n in untranslated_reads)
        + "\nDo not write MEASURE() for them. A measure that cannot be written without one: "
        'success=false with "needs": {"kind": "missing_measure", "on": "<its name>"}.\n'
    )


def _build_user_prompt(
    measure_name: str,
    dax_expression: str,
    base_names: set[str],
    original_to_snake: dict[str, str],
    table_context: str = "",
    domain_context: str = "",
    time_intel_enabled: bool = False,
    rejection_line: str = "",
    references: list[str] | None = None,
    untranslated_reads: list[str] | None = None,
    hint: str = "",
    note: str = "",
) -> str:
    """Build the user prompt with context.

    ``table_context`` is a pre-formatted block describing the fact table this
    measure is allocated to (source table, available columns, joins, filters).
    It goes in the VARIABLE user message (not the cached skill prefix) so the
    LLM emits real column/join names instead of guessing — while the corpus
    stays cacheable. Stable within a table, so cheap relative to the corpus.

    ``domain_context`` is optional customer-supplied business context, appended
    the same way (see ``_domain_context_block``).

    ``references`` / ``untranslated_reads``: the ``MEASURE()`` names and the untranslated reads of
    the family this measure was sent in (``dax_llm_families.family_references``), as the batch
    prompt lists them. ``hint``: reconciliation feedback; ``note``: a retry's reason. Without the
    family's list the first 50 names of ``base_names`` are listed, as before.
    """
    available_measures = ", ".join(
        references if references is not None else sorted(base_names)[:50]
    )
    ctx_block = f"\n## Fact table context\n{table_context}\n" if table_context else ""
    dc_block = _domain_context_block(domain_context)
    ti_block = _time_intel_directive(time_intel_enabled)
    token_rule = TOKEN_RULE if has_sentinel(dax_expression) else ""
    dax_expression = sentinels_to_tokens(dax_expression)
    hint_line = (
        f"\nPREVIOUS ATTEMPT MISMATCHED POWER BI — FIX IT: {hint}" if hint else ""
    )
    note_line = f"\n{note}" if note else ""

    return f"""Translate this DAX measure to Spark SQL for a UC Metric View.
{ctx_block}{dc_block}{ti_block}
## Measure
Name: {measure_name}

## DAX Expression
{dax_expression}{rejection_line}{hint_line}{note_line}

## Available MEASURE() references (already translated)
{available_measures}
{_missing_block(untranslated_reads)}
## Instructions
- Use ONLY the source columns / join aliases listed in the fact table context above; do not invent column names.
- Honour the domain context above (terminology, business rules, calendar) when interpreting the measure's intent.
- If referencing another measure, use MEASURE(snake_case_name)
- Column references: source.column_name (fact) or alias.column_name (joined dimension)
{WINDOW_INSTRUCTIONS}{token_rule}- Return JSON with success, sql_expr, dax_class, confidence, explanation"""


def _build_batch_user_prompt(
    measures: list[TranslationResult],
    base_names: set[str],
    table_context: str = "",
    feedback: dict | None = None,
    domain_context: str = "",
    time_intel_enabled: bool = False,
    notes: Mapping[str, str] | None = None,
    references: list[str] | None = None,
    untranslated_reads: list[str] | None = None,
) -> str:
    """Build ONE user prompt covering all measures in a batch.

    The fact-table context (source table, columns, joins, filters) is included
    ONCE for the whole batch — every measure in a ``translate_batch_with_llm``
    call belongs to the same table_key, so they share it. This is what makes
    batching cheap: the big shared context and the corpus system prefix are sent
    once, not once per measure.

    ``notes``: a line per measure (Power BI name) for a retry: why the previous answer was
    refused, or the route to take. ``references``: the ``MEASURE()`` names to list (the family's,
    ``dax_llm_families.family_references``); the first 50 of ``base_names`` when None.
    ``untranslated_reads``: measures the batch reads that have no translation.
    """
    available_measures = ", ".join(
        references if references is not None else sorted(base_names)[:50]
    )
    ctx_block = f"\n## Fact table context\n{table_context}\n" if table_context else ""
    dc_block = _domain_context_block(domain_context)
    ti_block = _time_intel_directive(time_intel_enabled)
    lines = []
    for i, m in enumerate(measures, start=1):
        entry = (
            f"{i}. name: {m.original_name}\n"
            f"   DAX: {sentinels_to_tokens(m.dax_expression)}"
        )
        # Reconciliation feedback (iterative loop): a prior cycle's SQL for this
        # measure did NOT match Power BI — show the model where it diverged so it
        # corrects THIS measure rather than repeating the same translation.
        # Feedback may be keyed by the PBI measure name (original_name) or the
        # UCMV measure name (measure_name) — reconciliation reports the latter.
        _fb = feedback or {}
        hint = _fb.get(m.original_name) or _fb.get(m.measure_name)
        if hint:
            entry += f"\n   PREVIOUS ATTEMPT MISMATCHED POWER BI — FIX IT: {hint}"
        entry += _rule_rejection_line(m)
        note = (notes or {}).get(m.original_name)
        if note:
            entry += f"\n   {note}"
        lines.append(entry)
    measures_block = "\n".join(lines)
    # Retrieval: inject deep UCMV-legal references for the long-tail DAX functions
    # this batch uses (skips functions already taught deeply in the cached prefix).
    # Goes in the VARIABLE user message so the corpus prefix stays cacheable.
    func_refs = render_function_refs(m.dax_expression for m in measures)
    # A what-if parameter is shown by name, with the rule for it (what_if_parameter_route).
    token_rule = (
        TOKEN_RULE if any(has_sentinel(m.dax_expression) for m in measures) else ""
    )
    missing_block = _missing_block(untranslated_reads)
    return f"""Translate the following {len(measures)} DAX measures to Spark SQL for a UC Metric View, using the shared fact-table context below.
{ctx_block}{dc_block}{ti_block}
## Available MEASURE() references (already translated)
{available_measures}
{missing_block}{func_refs}
## Measures to translate
{measures_block}

## Instructions
- Use ONLY the source columns / join aliases listed in the fact table context above; do not invent column names.
- Honour the domain context above (terminology, business rules, calendar) when interpreting each measure's intent.
- If referencing another measure, use MEASURE(snake_case_name)
- Column references: source.column_name (fact) or alias.column_name (joined dimension)
{WINDOW_INSTRUCTIONS}{token_rule}- Translate each measure from ITS OWN DAX only: a filter, column or literal of another measure in this list never belongs to it.
- Return a JSON ARRAY with one object per measure, echoing "measure_name" exactly as given."""
