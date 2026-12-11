"""Review drafts: the SQL of an LLM answer that a guard refused, kept for a reviewer.

When the LLM fallback proposes SQL for a measure and a guard refuses it (the sanitizer and answer
checks in ``dax_llm_fallback._apply_parsed``, the borrowed-filter check, the shape test, the
approximation text rule), the refusal stays the measure's ``skip_reason`` and the proposed SQL is
kept here as ``measure.review_draft``: ``{"sql", "note", "objection"}``.

A draft is NOT a translation. Nothing in this module sets ``is_translatable``, ``sql_expr`` or a
count, and no emitter renders a measure from it. Readers only show it: the untranslated comment
block of the view's YAML, ``review.csv`` (``draft_sql``, ``draft_objection``), ``report.md`` and
``limitations["review_drafts"]``. A placed translation discards the draft (``discard``).

A plain decline (no SQL offered) has no draft. Text is redacted with the backend's secret
detector before it is kept, and capped at ``DRAFT_CHARS`` characters.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping

from src.services.security.secret_leak_detector import redact

from .data_classes import MetricViewSpec, TranslationResult

#: Longest draft text kept (SQL, note or objection); a cut one ends with an ellipsis.
DRAFT_CHARS = 2000
_ELLIPSIS = "…"


def _clip(text: object) -> str:
    """The text, redacted first (a cut must not leave half a secret), then capped."""
    value = redact(str(text or ""))
    if len(value) <= DRAFT_CHARS:
        return value
    return value[: DRAFT_CHARS - len(_ELLIPSIS)] + _ELLIPSIS


def model_note(answer: Mapping[str, object] | None) -> str:
    """The model's own line on its answer: its ``approximation``, else its ``explanation``."""
    if not answer:
        return ""
    for key in ("approximation", "explanation"):
        text = " ".join(str(answer.get(key) or "").split())
        if text:
            return text
    return ""


def capture(
    measure: TranslationResult, sql: object, objection: str, note: str = ""
) -> None:
    """Keep ``sql`` as the measure's review draft, with the guard's ``objection``. A call with no
    SQL keeps nothing (a decline has no draft) and leaves an earlier draft as it was."""
    body = _clip(sql)
    if not body.strip():
        return
    measure.review_draft = {
        "sql": body,
        "note": _clip(note),
        "objection": _clip(objection),
    }


def discard(measure: TranslationResult) -> None:
    """Drop the measure's draft: it has been placed as a translation."""
    measure.review_draft = None


def _drafted(
    specs: Mapping[str, MetricViewSpec],
) -> Iterator[tuple[str, TranslationResult]]:
    """Each untranslated measure that carries a draft, by table key."""
    for key, spec in sorted(specs.items()):
        for measure in spec.untranslatable:
            if measure.review_draft:
                yield key, measure


def listing(specs: Mapping[str, MetricViewSpec]) -> dict[str, object]:
    """The answer's ``limitations["review_drafts"]``: how many measures carry a draft, and each
    with its table, name and the guard's objection. Drafts are in no count of placed or stated
    measures."""
    rows = [
        {
            "table": key,
            "measure": measure.measure_name,
            "original_name": measure.original_name,
            "objection": (measure.review_draft or {}).get("objection", ""),
        }
        for key, measure in _drafted(specs)
    ]
    return {"count": len(rows), "measures": rows}
