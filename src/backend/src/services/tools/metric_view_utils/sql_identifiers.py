"""Bare names in a translated measure's SQL that the view's source does not have (pure).

A translated measure is SQL over the view's source columns, its ``MEASURE()`` references and
its parameters. A DAX variable the translation did not resolve is none of these: ``DIVIDE(A, C)``
with ``var a`` and ``var c`` left behind becomes ``A / NULLIF(C, 0)``, and the warehouse refuses
the whole view with ``UNRESOLVED_COLUMN`` on ``A``. ``unknown_identifiers`` lists those names, so
the translator that wrote them can refuse the measure with the names instead.
"""

from __future__ import annotations

import re
from collections.abc import Iterable
from typing import TYPE_CHECKING

from .sql_measure_sanitizer import not_emitted_reason

if TYPE_CHECKING:
    from .data_classes import MetricViewSpec

#: SQL words, types and literals a measure may use without naming a column.
_SQL_WORDS = frozenset(
    """AND OR NOT NULL IS IN AS CASE WHEN THEN ELSE END WHERE FILTER TRUE FALSE DISTINCT
    BETWEEN LIKE ILIKE CAST INT INTEGER BIGINT SMALLINT TINYINT DOUBLE FLOAT DECIMAL NUMERIC
    STRING BOOLEAN VARCHAR DATE TIMESTAMP INTERVAL BY SOURCE MEASURE""".split()
)
_STRING_LITERAL = re.compile(r"'(?:[^']|'')*'")
_MEASURE_REF = re.compile(r"\bMEASURE\s*\(\s*`?\w+`?\s*\)", re.IGNORECASE)
#: A bare name (or a backticked one) that is not a function call, a qualifier or a part of one.
_BARE_NAME = re.compile(r"(?<![\w.`])(?:`([^`]+)`|([A-Za-z_]\w*))(?![\w`]|\s*[.(])")


def unknown_identifiers(sql: str, known: Iterable[str]) -> list[str]:
    """The bare names of ``sql`` that are neither a name in ``known`` (in any case), nor a SQL
    word, a type, a function, a ``MEASURE()`` reference, a string literal or a qualified name
    (``alias.column``). Empty when every name is one of those. A DAX variable the translation
    did not resolve is such a name (``A`` in ``A / NULLIF(C, 0)``)."""
    text = _MEASURE_REF.sub(" ", _STRING_LITERAL.sub("''", sql))
    columns = {c.lower() for c in known}
    out: list[str] = []
    for match in _BARE_NAME.finditer(text):
        name = match.group(1) or match.group(2)
        if name.upper() in _SQL_WORDS or name.lower() in columns or name in out:
            continue
        out.append(name)
    return out


def known_view_names(spec: MetricViewSpec) -> list[str]:
    """The names a single-fact view's measures may read bare: the source's columns (the fact's
    and its derived ones), its dimensions and its parameters."""
    names = [*spec.fact_columns, *spec.derived_source_columns]
    names += [str(d.get("name")) for d in spec.dimensions if d.get("name")]
    names += [str(p.get("name")) for p in spec.parameters or [] if p.get("name")]
    return names


def refuse_unresolved_names(spec: MetricViewSpec) -> dict[str, str]:
    """Move every translated non-base measure of a single-fact view whose SQL reads a bare name
    the view does not have to the untranslated list, with the reason. Returns the reasons by
    measure name. Nothing is checked while the view's column list is unknown: a name cannot be
    called unknown without it."""
    if not spec.fact_columns:
        return {}
    known = known_view_names(spec)
    reasons: dict[str, str] = {}
    for measure in list(spec.measures):
        if getattr(measure, "category", "") == "base" or not measure.sql_expr:
            continue
        bad = unknown_identifiers(str(measure.sql_expr), known)
        if not bad:
            continue
        reason = (
            "reads "
            + ", ".join(bad)
            + ", which the view's source does not have (a DAX variable or name the "
            "translation did not resolve)"
        )
        spec.measures.remove(measure)
        measure.is_translatable = False
        measure.sql_expr = None
        measure.skip_reason = not_emitted_reason(reason)
        if spec.untranslatable is None:
            spec.untranslatable = []
        spec.untranslatable.append(measure)
        reasons[str(measure.measure_name)] = measure.skip_reason
    return reasons
