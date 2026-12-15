"""Joins, dimensions and measures of a bound metric view, checked against its views' real columns.

Read mode binds each metric view to its source-layer views. When the real columns of those views
are known (``source_columns.py``), an item that reads a column its view does not have cannot
deploy: the whole view fails, and the healer removes what it can name. Such an item is removed
here, with the reason, before the writer sees it:

* a join whose ON clause reads a column its view (or the fact's view) lacks is dropped;
* a dimension or measure that reads a column its view lacks, or a join that was dropped, is
  dropped with its reason. A measure goes to the untranslated list, a dimension to the gaps.

Pure functions: no I/O.
"""

from __future__ import annotations

import dataclasses
import re
from collections.abc import Mapping

from .calendar_match import without_limit
from .data_classes import MetricViewSpec, TranslationResult
from .source_columns import (
    QUALIFIER,
    bare_columns_read,
    columns_read,
    rebind_dropped_join_columns,
)
from .source_layer_binding import normalized_name


@dataclasses.dataclass
class SourceGap:
    """One item the guard removed from a view, and why."""

    view: str
    kind: str  # "join" | "dimension" | "measure"
    name: str
    reason: str

    def to_dict(self) -> dict[str, str]:
        return {
            "view": self.view,
            "kind": self.kind,
            "name": self.name,
            "reason": self.reason,
        }


@dataclasses.dataclass
class GuardResult:
    """What is left of a bound view, the removed measures and the gaps."""

    joins: list[dict]
    dimensions: list[dict]
    measures: list[TranslationResult]
    removed_measures: list[TranslationResult]
    gaps: list[SourceGap]


def view_key_by_name(views: Mapping[str, str]) -> dict[str, str]:
    """``{normalized view name: PBI table key}`` for the bound views' names."""
    return {normalized_name(name): key for key, name in views.items()}


#: Said of a column of a view whose columns are not known (``SELECT *``) but that is one of the
#: calculated columns the view leaves as a TODO.
TODO_NOTE = " (a DAX calculated column its source view leaves as a TODO)"


def _missing(
    text: str,
    alias: str,
    columns: frozenset[str] | None,
    parameter_names: frozenset[str] = frozenset(),
    absent: frozenset[str] = frozenset(),
) -> list[str]:
    """Columns the expression reads through ``alias`` that the view does not have (sorted).

    For the fact (``alias`` is the fact qualifier) a column written without a qualifier is read
    from the fact too: Databricks resolves it against the fact's own columns, so a measure that
    names a column the fact lacks fails the deploy whichever way it is written. A bare name that
    is one of the view's ``parameter_names`` is a parameter, not a column, and is not counted.
    With the view's columns unknown (None), only the ``absent`` ones are missing: the TODO
    calculated columns of a ``SELECT *`` view."""
    if columns is None and not absent:
        return []
    read = columns_read(text, alias)
    if alias == QUALIFIER:
        read |= bare_columns_read(text) - parameter_names
    if columns is None:
        return sorted(read & absent)
    return sorted(read - columns)


def _note(columns: frozenset[str] | None) -> str:
    return TODO_NOTE if columns is None else ""


def guard_view(
    key: str,
    *,
    joins: list[dict],
    dimensions: list[dict],
    measures: list[TranslationResult],
    fact_columns: frozenset[str] | None,
    columns_by_key: Mapping[str, frozenset[str]],
    key_by_view: Mapping[str, str],
    parameter_names: frozenset[str] = frozenset(),
    unresolvable: Mapping[str, str] | None = None,
    absent_by_key: Mapping[str, frozenset[str]] | None = None,
) -> GuardResult:
    """Check one bound view. ``fact_columns`` is None when the fact's columns are not known;
    ``columns_by_key`` holds the known columns (lower case) of each joined view.
    ``parameter_names``: the view's own parameters, read bare in a measure; the only bare
    names that are not checked against the fact's columns. ``unresolvable``: joins (by name)
    dropped whatever the columns say, with the reason (``unresolvable_joins``).
    ``absent_by_key``: for a view whose columns are NOT known (``SELECT *``), the columns
    (lower case) known not to be there: the calculated columns it leaves as a TODO."""
    absent_by_key = absent_by_key or {}
    fact_absent = absent_by_key.get(key, frozenset())
    gaps: list[SourceGap] = []
    kept_joins: list[dict] = []
    join_cols: dict[str, frozenset[str] | None] = {}
    join_absent: dict[str, frozenset[str]] = {}
    dropped: set[str] = set()
    for join in joins:
        alias = str(join.get("name") or "")
        on = str(join.get("join_on") or join.get("on") or "")
        target = key_by_view.get(normalized_name(str(join.get("source") or "")))
        cols = columns_by_key.get(target) if target else None
        join_cols[alias] = cols
        join_absent[alias] = (
            absent_by_key.get(target, frozenset()) if target else frozenset()
        )
        reason = (unresolvable or {}).get(alias, "")
        fact_gap = _missing(on, QUALIFIER, fact_columns, absent=fact_absent)
        join_gap = _missing(on, alias, cols, absent=join_absent[alias])
        if not reason and fact_gap:
            reason = f"its ON clause reads {', '.join(fact_gap)}, which the fact's source view does not have{_note(fact_columns)}"
        elif not reason and join_gap:
            reason = f"its ON clause reads {', '.join(join_gap)}, which the source view of {target} does not have{_note(cols)}"
        if reason:
            dropped.add(alias)
            gaps.append(SourceGap(key, "join", alias, reason))
            continue
        kept_joins.append(join)

    def reason_for(text: str) -> str:
        if not text:
            return ""
        for alias in sorted(dropped):
            if re.search(rf"(?<![\w.]){re.escape(alias)}\.", text):
                return f"reads join {alias}, which is not in the view"
        missing = _missing(text, QUALIFIER, fact_columns, parameter_names, fact_absent)
        if missing:
            return f"reads column {', '.join(missing)}, which the fact's source view does not have{_note(fact_columns)}"
        for alias, cols in join_cols.items():
            if alias in dropped:
                continue
            gap = _missing(
                text, alias, cols, absent=join_absent.get(alias, frozenset())
            )
            if gap:
                return f"reads column {', '.join(gap)}, which the source view of join {alias} does not have{_note(cols)}"
        return ""

    # Decide each dimension first: "own" (the fact's own column of a dropped join), "drop" (with a
    # reason) or "keep".
    decided: list[tuple[dict, str, str, str]] = []
    for dim in dimensions:
        expr = str(dim.get("expr") or "")
        own = rebind_dropped_join_columns(expr, dropped, fact_columns)
        # A column of a dropped join that the fact has itself (a period, a date, a cast of one).
        # The rebound text must still read only what the view has.
        if own and not reason_for(own):
            decided.append((dim, "own", own, ""))
            continue
        reason = reason_for(expr)
        decided.append((dim, "drop" if reason else "keep", "", reason))
    # A name with a dropped dimension is taken by nothing else, whatever the order: another join's
    # dimension of that name (an alternative calendar, say) would otherwise read a different table
    # under the name the view had. Without real columns the writer kept the first such name; the
    # removal is recorded with the reason.
    dropped_names = {
        str(dim.get("name") or "").lower()
        for dim, status, _, _ in decided
        if status == "drop"
    }
    kept_dims: list[dict] = []
    for dim, status, own, reason in decided:
        name = str(dim.get("name") or "")
        if status == "own":
            kept_dims.append({**dim, "expr": own})
        elif status == "drop":
            gaps.append(SourceGap(key, "dimension", name, reason))
        elif name.lower() in dropped_names:
            gaps.append(
                SourceGap(
                    key,
                    "dimension",
                    name,
                    "a dimension of the same name was dropped or reads the fact's column; "
                    "this one of another join would replace it",
                )
            )
        else:
            kept_dims.append(dim)

    kept_measures: list[TranslationResult] = []
    removed: list[TranslationResult] = []
    for measure in measures:
        if dropped and measure.sql_expr:
            # A time-intelligence window limited to the calendar's matched rows: with the
            # calendar's join gone it orders by the fact's own column (calendar_match.py).
            measure.sql_expr = without_limit(str(measure.sql_expr), dropped)
        reason = reason_for(str(measure.sql_expr or ""))
        if not reason:
            kept_measures.append(measure)
            continue
        measure.is_translatable = False
        measure.sql_expr = None
        measure.window_spec = None
        measure.skip_reason = f"not emitted: {reason}"
        removed.append(measure)
        gaps.append(SourceGap(key, "measure", measure.measure_name, reason))
    return GuardResult(kept_joins, kept_dims, kept_measures, removed, gaps)


def guard_bound_spec(
    key: str,
    spec: MetricViewSpec,
    *,
    columns_by_key: Mapping[str, frozenset[str]],
    key_by_view: Mapping[str, str],
    absent_by_key: Mapping[str, frozenset[str]] | None = None,
) -> tuple[MetricViewSpec, GuardResult]:
    """The bound spec with the guarded joins, dimensions and measures, and what was removed.

    The input spec is not mutated: its lists are replaced in the returned copy. A query built
    around the fact's view (``source_template``) adds its columns to the view's.
    ``absent_by_key``: see ``guard_view``."""
    fact_columns = columns_by_key.get(key)
    if fact_columns is not None and spec.source_template and spec.source_sql:
        fact_columns = fact_columns | {c.lower() for c in spec.derived_source_columns}
    if absent_by_key and key in absent_by_key and spec.derived_source_columns:
        derived = {c.lower() for c in spec.derived_source_columns}
        absent_by_key = {**absent_by_key, key: absent_by_key[key] - derived}
    result = guard_view(
        key,
        joins=list(spec.joins),
        dimensions=list(spec.dimensions),
        measures=list(spec.measures),
        fact_columns=fact_columns,
        columns_by_key=columns_by_key,
        key_by_view=key_by_view,
        parameter_names=frozenset(str(p.get("name", "")) for p in spec.parameters),
        absent_by_key=absent_by_key,
    )
    guarded = dataclasses.replace(
        spec,
        joins=result.joins,
        dimensions=result.dimensions,
        measures=result.measures,
        untranslatable=[*spec.untranslatable, *result.removed_measures],
    )
    return guarded, result
