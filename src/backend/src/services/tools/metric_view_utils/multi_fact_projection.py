"""What a combined view (``multi_fact_views.py``) writes: its measures and dimensions spelled
as the union's columns, the dimensions of its conformed join keys, and the check that every
measure the writer keeps is written.

* **Spelling.** A translated measure may name a column as the DAX does (``source.Y``) where
  the union projects the fact's own spelling (``y``). The writer checks names case-sensitively
  and drops such a measure, so the combined view came out with no measure at all. Every
  ``source.<col>`` of the combined measures and dimensions is written as the union's spelling.
* **Join keys.** A combined view exposes each conformed join's key under the fact-side name
  the single-fact views use (``comp_code``, read from the dimension table through the join),
  as long as no dimension of the view reads that key already.
* **Settling.** The combined view is written once, as the writer would, and a combining
  measure the writer leaves out moves to the view's untranslated list with the writer's reason
  (as ``emitted_measures.report_unemitted`` does for every other view). A copied fact measure
  that is left out is only dropped here: it is on its fact's view.

Pure, apart from the writer call in ``settle``.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from copy import deepcopy
from dataclasses import replace
from typing import TYPE_CHECKING

from .data_classes import MetricViewSpec, TranslationResult
from .emitted_measures import _written, unwritten_reason
from .multi_fact_sql import (
    aggregate_calls,
    aggregate_fact,
    source_reads,
    spell_source_refs,
)
from .utils import col_to_readable, to_snake_case

if TYPE_CHECKING:
    from .multi_fact_builder import _Join
    from .pipeline import MetricViewPipeline

_AND = re.compile(r"\bAND\b", re.IGNORECASE)


def spell_all(
    dims: Iterable[Mapping[str, object]],
    measures: Iterable[TranslationResult],
    order: Sequence[str],
) -> tuple[list[dict], list[TranslationResult]]:
    """The dimensions and measures with every ``source.<col>`` spelled as the union's column."""
    out_dims = [
        {**d, "expr": spell_source_refs(str(d.get("expr") or ""), order)} for d in dims
    ]
    out_measures = [
        replace(m, sql_expr=spell_source_refs(m.sql_expr, order)) if m.sql_expr else m
        for m in measures
    ]
    return out_dims, out_measures


def _key_pairs(join: _Join) -> list[tuple[int, str]]:
    """(index of the union key, dimension column) of each equality of the join's ``on``."""
    alias = re.escape(join.alias)
    fact_first = re.compile(
        rf"^\s*source\.`?(\w+)`?\s*=\s*`?{alias}`?\.`?(\w+)`?\s*$", re.IGNORECASE
    )
    dim_first = re.compile(
        rf"^\s*`?{alias}`?\.`?(\w+)`?\s*=\s*source\.`?(\w+)`?\s*$", re.IGNORECASE
    )
    pairs: list[tuple[int, str]] = []
    for part in _AND.split(str(join.join.get("join_on") or "")):
        m = fact_first.match(part)
        if m:
            key, col = m.group(1), m.group(2)
        else:
            m = dim_first.match(part)
            if not m:
                continue
            col, key = m.group(1), m.group(2)
        if key in join.keys:
            pairs.append((join.keys.index(key), col))
    return pairs


def arm_columns(
    columns: Mapping[str, str], via: Mapping[str, str], have: frozenset[str] | None
) -> dict[str, str]:
    """The union columns one fact's arm reads from its own columns. A column its emitted
    source does not have is NULL in that arm, not ``f.<col>``: the item that read it was
    removed at emit (``source_column_guard``), so the union cannot read it either. Columns
    read through a join (``via``) are kept. ``have`` None: the fact's columns are unknown.
    """
    if have is None:
        return dict(columns)
    return {
        out: own for out, own in columns.items() if out in via or own.lower() in have
    }


def unreadable_reason(sql: str, have: Mapping[str, frozenset[str] | None]) -> str:
    """Why a combining measure cannot be written on the union, or ``""``: an aggregate of one
    fact reads a column that fact's emitted source lacks. Its arm pads that column with NULL,
    so the measure would be a silent wrong value rather than an error."""
    for call in aggregate_calls(sql):
        text = call.text(sql)
        fact = aggregate_fact(text)
        cols = have.get(fact) if fact else None
        if cols is None:
            continue
        gone = sorted(source_reads(text) - cols)
        if gone:
            return (
                f"reads column {', '.join(gone)}, which the source view of {fact} "
                "does not have"
            )
    return ""


def join_key_dimensions(
    joins: Sequence[_Join],
    joiners: Mapping[str, set[str]],
    dims: Sequence[Mapping[str, object]],
) -> tuple[list[dict], dict[str, set[str]]]:
    """The dimensions for the conformed join keys no dimension of the view reads yet, and the
    facts each reaches (the facts that have the join)."""
    have = {str(d.get("expr") or "").replace("`", "").lower() for d in dims}
    taken = {str(d.get("name") or "").lower() for d in dims}
    new: list[dict] = []
    reach: dict[str, set[str]] = {}
    for join in joins:
        for index, dim_col in _key_pairs(join):
            expr = f"{join.alias}.{dim_col}"
            if expr.lower() in have or not join.own_keys:
                continue
            own = join.own_keys[sorted(join.own_keys)[0]][index]
            name = to_snake_case(own)
            twins = _twins(join, joins, dim_col)
            if len(twins) > 1:
                expr = (
                    "COALESCE(" + ", ".join(f"{t.alias}.{dim_col}" for t in twins) + ")"
                )
            if name.lower() in taken:
                name = f"{name}_{join.alias}"
            if name.lower() in taken:
                continue
            have.add(expr.lower())
            taken.add(name.lower())
            new.append(
                {
                    "name": name,
                    "expr": expr,
                    "comment": (
                        f"{col_to_readable(name)}; read from {join.alias} through the join, "
                        "as Power BI groups by the dimension's column"
                    ),
                }
            )
            reach[name] = set().union(
                *(set(joiners.get(t.alias, set())) for t in twins)
            )
    return new, reach


def _twins(join: _Join, joins: Sequence[_Join], dim_col: str) -> list[_Join]:
    """``join`` and every other join of the view that reads the same column (``dim_col``)
    of the same dimension table: a fact that reaches the table through its own join (a cast
    key is a separate union join) reads the same value through its alias."""
    source = str(join.join.get("source") or "").lower()
    out = [join]
    for other in joins:
        if other is join or str(other.join.get("source") or "").lower() != source:
            continue
        on = str(other.join.get("join_on") or other.join.get("on") or "")
        reads = re.findall(rf"(?<![\w.`]){re.escape(other.alias)}\.`?(\w+)`?", on)
        if any(col.lower() == dim_col.lower() for col in reads):
            out.append(other)
    return out


#: SQL words, types and literals a combining measure may use without naming a column.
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
    """The bare names of a combining measure's SQL that are neither a column of the combined
    source (``known``, in any case), nor a SQL word, nor a function, nor a ``MEASURE()``
    reference, nor a string literal. A DAX variable the translation did not resolve (``A`` in
    ``DIVIDE(A, C)``) is one: the union has no such column, and the warehouse refuses the view.
    """
    text = _MEASURE_REF.sub(" ", _STRING_LITERAL.sub("''", sql))
    columns = {c.lower() for c in known}
    out: list[str] = []
    for match in _BARE_NAME.finditer(text):
        name = match.group(1) or match.group(2)
        if name.upper() in _SQL_WORDS or name.lower() in columns or name in out:
            continue
        out.append(name)
    return out


def refuse_unknown_identifiers(
    spec: MetricViewSpec,
    names: set[str],
    known: Iterable[str],
) -> dict[str, str]:
    """Move every combining measure (its Power BI name in ``names``) that reads a name the
    combined source does not have to the untranslated list, with the reason. Run before
    ``settle``: a measure with such a name is refused by the warehouse, and when it is the
    view's only measure the view cannot be healed (healing removes what the error names, and
    an empty view is not deployed). Returns the reasons by Power BI name."""
    columns = list(known)
    reasons: dict[str, str] = {}
    for measure in [
        m for m in spec.measures if m.original_name in names and m.sql_expr
    ]:
        bad = unknown_identifiers(str(measure.sql_expr), columns)
        if not bad:
            continue
        reason = (
            "multi-fact view: reads "
            + ", ".join(bad)
            + ", which the combined source does not have (a DAX variable or name the "
            "translation did not resolve)"
        )
        spec.measures.remove(measure)
        measure.skip_reason = reason
        measure.is_translatable = False
        measure.sql_expr = None
        measure.window_spec = None
        spec.untranslatable.append(measure)
        reasons[str(measure.original_name)] = reason
    return reasons


def settle(
    pipeline: MetricViewPipeline,
    key: str,
    spec: MetricViewSpec,
    names: set[str],
) -> dict[str, str]:
    """Remove from ``spec`` every measure the writer would leave out, until the written view is
    stable. A combining measure (its Power BI name in ``names``) moves to the untranslated list
    with the writer's reason, which is returned by its Power BI name; a copied fact measure is
    dropped from this view only. A view the writer cannot read is left as it is."""
    reasons: dict[str, str] = {}
    for _ in range(len(spec.measures) + 1):
        written = _written(pipeline._written_yaml(key, deepcopy(spec)))
        if written is None:
            break
        written_names, dimensions = written
        gone = [
            m
            for m in spec.measures
            if m.dax_expression and m.sql_expr and m.measure_name not in written_names
        ]
        if not gone:
            break
        for measure in gone:
            spec.measures.remove(measure)
            if measure.original_name not in names:
                continue
            reason = "multi-fact view: " + unwritten_reason(
                measure, dimensions, spec, written_names
            )
            measure.skip_reason = reason
            measure.is_translatable = False
            measure.sql_expr = None
            measure.window_spec = None
            spec.untranslatable.append(measure)
            reasons[str(measure.original_name)] = reason
    return reasons
