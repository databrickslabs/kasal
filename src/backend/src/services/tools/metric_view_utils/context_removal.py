"""CALCULATE filters that remove the query's context, expressed as windows of the view.

``CALCULATE([M], ALL(Dim[col]))``, ``ALL(Dim)`` and ``REMOVEFILTERS(...)`` ask for the value of M
over every member of the removed dimension. A metric view has no such filter, but a window does:
a window with ``range: all`` is the entire partition, and it ignores the query's grouping and
filter on the dimension it orders by (Databricks docs, "Window measures", range ``all``). Probed on
a scratch schema (see ``src/docs/powerbi/tool-86-uc-metric-view-generator.md``): grouped by the
removed dimension, grouped by another, filtered on the removed one, filtered on another, no
grouping, two removed dimensions, a joined dimension, a share of total, and with a prior-period or
to-date window.

So a removal is the measure's own single aggregate plus one ``range: all`` window per removed
dimension of the view. For each removed target:

* the view has a dimension that is exactly the removed column (or the removed month level): a window;
* no dimension of the view reads the removed table or column: a view query cannot filter on it, so
  the removal changes nothing and the measure is its own aggregate (no window);
* anything else (a derived dimension reads the column, the view has no month of a calendar, the
  measure is not one aggregate, ``ALLSELECTED``): the measure is not translated, with the reason.

With the option ``approximations: label`` (the default), a rule reads ``ALLSELECTED(T[c])`` as
``ALL(T[c])`` and the measure carries an approximation that says so (``approximations.py``); the
target is marked, so the label is set when the window is placed. ``off``: refused as above.

Pure functions over the DAX text and the view spec: no I/O.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from typing import Optional, Protocol

from .dax_condition_sql import split_top_level_args
from .data_classes import MetricViewSpec, TranslationResult
from . import approximations, untranslated_reasons
from .replacing_filters import replacing_filter, table_alias
from .sql_measure_sanitizer import rejection_reason, sanitize_measure_name
from .utils import to_snake_case
from .translation_sentinels import REMOVED_PREFIX

_REMOVAL_CALL = re.compile(r"^\s*(ALL|REMOVEFILTERS)\s*\(", re.IGNORECASE)
_ALLSELECTED_CALL = re.compile(r"^\s*ALLSELECTED\s*\(", re.IGNORECASE)
_TARGET = re.compile(
    r"^\s*(?:'([^']+)'|([A-Za-z_]\w*))\s*"
    r"(?:\[\s*([^\]]+?)\s*\](?:\s*\.\s*\[\s*([^\]]+?)\s*\])?)?\s*$"
)
_AGGREGATE = re.compile(r"^(SUM|AVG|MIN|MAX|COUNT)\s*\(", re.IGNORECASE)
_FILTER_SUFFIX = re.compile(r"^FILTER\s*\(\s*WHERE\b.*\)$", re.IGNORECASE | re.DOTALL)
_NESTED_AGGREGATE = re.compile(r"\b(SUM|AVG|MIN|MAX|COUNT|MEASURE)\s*\(", re.IGNORECASE)
_MONTH_LEVEL = "month"
_MEASURE_CALL = re.compile(r"MEASURE\((\w+)\)", re.IGNORECASE)


def _close_index(text: str, open_at: int) -> int | None:
    """The index of the ``)`` closing the ``(`` at ``open_at`` (quoted text skipped)."""
    depth = 0
    in_string = False
    for index in range(open_at, len(text)):
        char = text[index]
        if char == "'":
            in_string = not in_string
        elif in_string:
            continue
        elif char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
            if depth == 0:
                return index
    return None


def single_aggregate(sql: str | None) -> bool:
    """Whether ``sql`` is one aggregate of the fact (optionally ``FILTER (WHERE ...)``) with no
    aggregate inside it: a window applies to one aggregate, not to a ratio or a sum of measures."""
    text = (sql or "").strip()
    head = _AGGREGATE.match(text)
    if head is None:
        return False
    close = _close_index(text, head.end() - 1)
    if close is None:
        return False
    rest = text[close + 1 :].strip()
    if rest and not _FILTER_SUFFIX.match(rest):
        return False
    return _NESTED_AGGREGATE.search(text[head.end() : close]) is None


def _target(argument: str) -> dict | None:
    """``'Calendar'[Date].[Month]`` -> {table, column, level}; ``Store`` -> {table} only."""
    match = _TARGET.match(argument)
    if match is None:
        return None
    table = match.group(1) or match.group(2)
    column, level = match.group(3), match.group(4)
    if level is not None and column is None:
        return None
    target: dict = {"table": table}
    if column is not None:
        target["column"] = column
    if level is not None:
        target["level"] = level
    return target


def split_removals(
    filter_text: str, allselected_as_all: bool = False
) -> tuple[list[str], list[dict]] | None:
    """The row filters left in a CALCULATE's filter arguments, and the targets removed by its
    ``ALL`` / ``REMOVEFILTERS`` arguments. None when a removal is not one this module can place
    (``ALLSELECTED``, or a target it does not parse). ``allselected_as_all``: an ``ALLSELECTED``
    of a target is read as its ``ALL``, the target marked ``allselected`` (an approximation)."""
    kept: list[str] = []
    removed: list[dict] = []
    for part in split_top_level_args(filter_text or ""):
        part = part.strip()
        if not part:
            continue
        selected = _ALLSELECTED_CALL.match(part)
        if selected and not allselected_as_all:
            return None
        call = selected or _REMOVAL_CALL.match(part)
        if call is None:
            kept.append(part)
            continue
        if not part.endswith(")"):
            return None
        arguments = split_top_level_args(part[call.end() : -1])
        if selected and not "".join(arguments).strip():
            return None  # ALLSELECTED() of every table: no target to read as ALL
        for argument in arguments:
            target = _target(argument)
            if target is None:
                return None
            if selected:
                target[approximations.ALLSELECTED_KEY] = True
            removed.append(target)
    return kept, removed


_CALCULATE_HEAD = re.compile(r"CALCULATE\s*\(", re.IGNORECASE)


def whole_dax_removal(dax: str | None, allselected_as_all: bool = False) -> list[dict]:
    """The targets a whole measure removes with ``ALL`` / ``REMOVEFILTERS``, when the measure is
    one ``CALCULATE(<aggregate or measure>, <filters>)`` whose filters include a removal; else [].

    The rules take the same removal from their own match (``translate_ref``). An answer the LLM
    wrote from the DAX is judged by this one, so its SQL gets the same windows (``_apply_one``).
    A removal inside a larger expression is not derived here: that answer keeps the refusal of
    the sanitizer. ``allselected_as_all`` (option ``approximations``): as for a rule, an
    ``ALLSELECTED`` target is read as ``ALL`` and marked, so the measure is labelled."""
    text = (dax or "").strip()
    head = _CALCULATE_HEAD.match(text)
    if head is None:
        return []
    close = _close_index(text, head.end() - 1)
    if close is None or text[close + 1 :].strip():
        return []
    arguments = split_top_level_args(text[head.end() : close])
    if len(arguments) < 2:
        return []
    split = split_removals(", ".join(arguments[1:]), allselected_as_all)
    return split[1] if split is not None else []


_PREDICATE_IN_SQL = re.compile(r"\b(FILTER\s*\(\s*WHERE|CASE\b|WHERE\b)", re.IGNORECASE)


def answer_keeps_removed(targets: list[dict], sql: str | None) -> str | None:
    """Why an answer's SQL still applies a filter the DAX removes, None when it does not.

    A removed column must not be read by the answer's predicates: the window removes the query's
    filter on it, but a predicate the SQL keeps would still filter the rows. A removed table (no
    column) is removed whole, so its answer has no predicate at all."""
    text = sql or ""
    for target in targets:
        if target.get("level") is not None:
            continue
        column = target.get("column")
        if column is None:
            if _PREDICATE_IN_SQL.search(text):
                return (
                    f"the answer keeps a predicate, but the DAX removes every filter of "
                    f"{target.get('table')}"
                )
            continue
        if re.search(rf"\b{re.escape(str(column))}\b", text, re.IGNORECASE) and _PREDICATE_IN_SQL.search(text):
            return f"the answer keeps a filter on {column}, which the DAX removes"
    return None


def has_removal(filter_text: str) -> bool:
    """Whether a CALCULATE's filter arguments remove context (``ALL``, ``REMOVEFILTERS``,
    ``ALLSELECTED``)."""
    return any(
        _REMOVAL_CALL.match(p) or _ALLSELECTED_CALL.match(p)
        for p in split_top_level_args(filter_text or "")
    )


def sentinel(removed: list[dict]) -> str:
    """The skip-reason sentinel a rule returns for a translated measure with removed context."""
    return REMOVED_PREFIX + json.dumps(removed, sort_keys=True)


def parse_removed(text: str) -> list[dict]:
    """The removed targets of a ``__REMOVED__:`` sentinel."""
    try:
        parsed = json.loads(text[len(REMOVED_PREFIX) :])
    except ValueError:
        return []
    return (
        [t for t in parsed if isinstance(t, dict)] if isinstance(parsed, list) else []
    )


def _refusal(filter_text: str) -> str:
    if re.search(r"\bALLSELECTED\s*\(", filter_text or "", re.IGNORECASE):
        return (
            f"{filter_text.strip()}: keeps the report's selections, which range: all drops too; "
            "no window of the view expresses it (not translated)"
        )
    return f"Untranslatable CALCULATE filter: {filter_text}"


class RemovalHost(Protocol):
    """What ``translate_ref`` needs of the DAX translator: its row-filter parser and the
    resolution of a measure reference."""

    def _parse_calculate_filters(
        self, filter_text: str, table_key: str
    ) -> Optional[list[str]]: ...

    def _resolve_measure_ref(
        self, ref_name: str, extra_filters: list[str]
    ) -> Optional[str]: ...


def translate_ref(
    host: RemovalHost, ref: Mapping[str, object], table_key: str
) -> tuple[str | None, str]:
    """Translate ``CALCULATE([M], <row filters>, ALL(...))`` for a rule: the SQL of M with the row
    filters, and the removal sentinel. ``(None, reason)`` when it is not one aggregate or a
    filter is not translatable."""
    text = str(ref.get("filter_text") or "")
    split = split_removals(text, bool(getattr(host, "approximate", False)))
    if split is None or not split[1]:
        return None, _refusal(text)
    kept, removed = split
    extra = host._parse_calculate_filters(", ".join(kept), table_key)
    if extra is None:
        return None, _refusal(text)
    name = str(ref.get("ref_name") or "")
    if not kept:
        # No row filter left: the view's measure of that name, windowed (see _leaf_reason).
        return f"MEASURE({sanitize_measure_name(to_snake_case(name))})", sentinel(
            removed
        )
    sql = host._resolve_measure_ref(name, extra)
    if not sql:
        return None, f"Cannot resolve [{name}]"
    if not single_aggregate(sql):
        return None, (
            f"CALCULATE removes filter context of [{name}], which is not one aggregate (a "
            "ratio or a sum of measures): a window applies to one aggregate only"
        )
    return sql, sentinel(removed)


def _norm(expr: object) -> str:
    return re.sub(r"[`\s]", "", str(expr or "")).lower()


def _reads(expr: object, alias: str, column: str | None = None) -> bool:
    """Whether the expression reads ``alias.column`` (any column when none is given)."""
    text = str(expr or "").replace("`", "").lower()
    body = re.escape(column.lower()) if column else r"\w+"
    return (
        re.search(rf"(?<![\w.]){re.escape(alias.lower())}\.{body}(?!\w)", text)
        is not None
    )


def _month_of(expr: object, alias: str, column: str) -> bool:
    pattern = (
        rf"^date_trunc\('month',(?:try_cast\()?{re.escape(alias.lower())}\."
        rf"{re.escape(column.lower())}(?:asdate\))?\)$"
    )
    return re.match(pattern, _norm(expr)) is not None


def _dimensions(spec: MetricViewSpec) -> list[dict]:
    return [d for d in spec.dimensions if isinstance(d, dict) and d.get("name")]


def dimensions_for(
    spec: MetricViewSpec, target: Mapping[str, object]
) -> list[str] | str:
    """The view dimensions a removed target windows over: ``[]`` when the view cannot be
    filtered by it (the removal changes nothing), the dimension names otherwise, or a string with
    the reason it cannot be placed."""
    table = str(target.get("table") or "")
    alias = table_alias(spec, table)
    if not alias:
        return []
    dims = _dimensions(spec)
    refs = [d for d in dims if _reads(d.get("expr"), alias)]
    if not refs:
        return []
    column = str(target["column"]) if target.get("column") is not None else None
    level = str(target["level"]) if target.get("level") is not None else None
    if level is not None:
        if level.lower() != _MONTH_LEVEL or column is None:
            return f"ALL('{table}'[{column}].[{level}]): only a month level is placed"
        months = [
            str(d["name"]) for d in refs if _month_of(d.get("expr"), alias, column)
        ]
        if months:
            return months
        return f"ALL('{table}'[{column}].[{level}]): the view has no month dimension of {table}"
    if column is None:
        plain = [
            d for d in refs if _norm(d.get("expr")) == f"{alias}.{_norm_column(d)}"
        ]
        if len(plain) != len(refs):
            return f"ALL('{table}'): a derived dimension of the view reads the table"
        return [str(d["name"]) for d in plain]
    exact = [d for d in refs if _norm(d.get("expr")) == f"{alias}.{column.lower()}"]
    derived = [
        d for d in refs if d not in exact and _reads(d.get("expr"), alias, str(column))
    ]
    if derived and target.get(approximations.ALLSELECTED_KEY):
        # The approximation of ALLSELECTED: every dimension that reads the column is windowed,
        # the derived ones too (the visual's grouping by a month of the date is what it drops).
        return [str(d["name"]) for d in [*exact, *derived]]
    if derived:
        return (
            f"ALL('{table}'[{column}]): a derived dimension of the view reads the column "
            f"({derived[0]['name']})"
        )
    if not exact:
        return []
    return [str(d["name"]) for d in exact]


def _norm_column(dimension: Mapping[str, object]) -> str:
    """The column name of a plain dimension ``alias.column`` (lower case)."""
    return _norm(dimension.get("expr")).split(".", 1)[-1]


def _windows_for(
    spec: MetricViewSpec, measure: TranslationResult
) -> tuple[list[dict] | None, str | None]:
    """The windows of a measure with removed context: ``(windows, None)``, or ``(None, reason)``
    when the removal cannot be placed."""
    if measure.window_spec:
        return (
            None,
            "CALCULATE removes filter context of a measure that is a window already",
        )
    windows: list[dict] = []
    for target in measure.removed_context:
        found = dimensions_for(spec, target)
        if isinstance(found, str):
            return None, found
        for name in found:
            if name not in [w["order"] for w in windows]:
                windows.append({"order": name, "range": "all"})
    return windows, None


def _leaf_reason(spec: MetricViewSpec, measure: TranslationResult) -> str | None:
    """Why the measure's aggregate cannot carry a window, None when it can. A measure that
    reads another measure of the view reads that measure's aggregate."""
    sql = str(measure.sql_expr or "")
    ref = _MEASURE_CALL.fullmatch(sql.strip())
    if ref is None:
        if not single_aggregate(sql):
            return "the measure is not one aggregate: a window applies to one aggregate only"
        if rejection_reason("", sql, windowed=True):
            return "the translation of the measure is refused (see the sanitizer)"
        return None
    target = next((m for m in spec.measures if m.measure_name == ref.group(1)), None)
    if target is None:
        return f"reads [{ref.group(1)}], which is not translated in this view"
    if not single_aggregate(target.sql_expr):
        return f"{ref.group(1)} is not one aggregate: a window applies to one aggregate only"
    return None


def _demote(spec: MetricViewSpec, measure: TranslationResult, reason: str) -> None:
    measure.is_translatable = False
    measure.approximation = ""
    measure.sql_expr = None
    measure.window_spec = None
    measure.removed_context = []
    measure.skip_reason = reason
    spec.measures.remove(measure)
    spec.untranslatable.append(measure)


def _demote_dependents(spec: MetricViewSpec, gone: set[str]) -> None:
    while True:
        dependents = [
            m
            for m in spec.measures
            if gone
            & {
                n.lower()
                for n in re.findall(r"MEASURE\s*\(\s*(\w+)\s*\)", str(m.sql_expr or ""))
            }
        ]
        if not dependents:
            return
        for measure in dependents:
            gone.add(measure.measure_name.lower())
            _demote(
                spec,
                measure,
                "uses a measure with removed filter context that is not in this view",
            )


def apply_windows(specs: Mapping[str, MetricViewSpec]) -> dict[str, list[str]]:
    """Place the windows of every measure with removed context, in each view. A measure whose
    removal cannot be placed is not translated; a measure whose removed dimensions the view does
    not have keeps its own value. Returns the windowed measures per view."""
    done: dict[str, list[str]] = {}
    for key, spec in specs.items():
        names = _apply_one(spec)
        if names:
            done[key] = names
    return done


def _apply_one(spec: MetricViewSpec) -> list[str]:
    windowed: list[str] = []
    gone: set[str] = set()
    for measure in list(spec.measures):
        if not measure.removed_context:
            continue
        reason = _leaf_reason(spec, measure)
        windows: list[dict] | None = None
        if reason is None:
            windows, reason = _windows_for(spec, measure)
        if reason:
            gone.add(measure.measure_name.lower())
            _demote(spec, measure, reason)
            continue
        if not measure.approximation:
            measure.approximation = approximations.allselected_text(
                measure.removed_context, [str(w["order"]) for w in windows or []]
            )
        measure.removed_context = []
        if windows:
            measure.window_spec = windows
            windowed.append(measure.measure_name)
    _demote_dependents(spec, gone)
    return windowed


def replacing_windows(specs: Mapping[str, MetricViewSpec]) -> dict[str, list[str]]:
    """A CALCULATE filter that REPLACES the query's filter on a view dimension (``replacing_filters``)
    becomes the filtered aggregate plus a ``range: all`` window over that dimension: the value
    ignores the query's grouping and filter on it, as the replaced filter does. Only for one
    aggregate that carries no window already; the rest keep the caveat."""
    done: dict[str, list[str]] = {}
    for key, spec in specs.items():
        names: list[str] = []
        for measure in spec.measures:
            if (
                measure.window_spec
                or measure.removed_context
                or measure.keep_filters
                or not single_aggregate(measure.sql_expr)
            ):
                continue
            found = replacing_filter(spec, measure.dax_expression or "")
            if found is None:
                continue
            measure.window_spec = [
                {"order": d, "range": "all"} for d in found.dimensions
            ]
            names.append(measure.measure_name)
        if names:
            done[key] = names
    return done


def is_windowed(measure: TranslationResult) -> bool:
    """Whether a measure is judged as a window: it carries one, or its removed context is placed
    later (its aggregate is then checked by ``_leaf_reason``)."""
    return bool(measure.window_spec) or bool(measure.removed_context)


def place_windows(specs: Mapping[str, MetricViewSpec]) -> list[str]:
    """Run the steps that need the views' dimensions, in order: the removed-context windows, the
    replacing-filter windows, and the named reasons. Returns the views that changed (their
    comments are rebuilt by the caller)."""
    changed: set[str] = set()
    changed.update(apply_windows(specs))
    changed.update(replacing_windows(specs))
    changed.update(untranslated_reasons.refine(specs))
    return sorted(changed)
