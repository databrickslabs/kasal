"""Measures that combine several facts, on one combined metric view (option ``multi_fact_views``).

The generator builds one metric view per fact. A measure that reads several facts
(``[A] + [B]``, ``DIVIDE([A], [B])``, a ``SWITCH`` over measures of different facts) has no
view of its own and is a gap. With ``multi_fact_views: conformed`` (default ``off``: nothing in
this module runs and every output is unchanged) each group of facts such measures connect gets
ONE more view, ``multi_fact_<fact>_<fact>…`` (bounded: ``multi_fact_builder.view_key``); the
facts' own views are not changed.

* Its source is a ``UNION ALL`` of the facts' rows, each arm reading exactly what the fact's
  own view reads (its source, its view filter) and tagged with its fact in ``kasal_fact``.
  Each arm carries its fact's columns under their own names; a column another arm does not
  have is ``NULL`` there. A union adds rows and never joins facts, so no row is multiplied.
* Every dimension join of the facts is declared once. Its key is a union column of its own
  (``kasal_<alias>_key``), filled by the arms of the facts that have that join (the same
  dimension table on the same dimension column: CONFORMED for them) and ``NULL`` in the other
  arms, so a dimension filters only the facts related to it, as in Power BI. A dimension on a
  fact's own column is read for that fact's rows only when another arm has a column of the
  same name.
* Every aggregate is restricted to its fact's rows with ``FILTER (WHERE source.kasal_fact =
  '<fact>')``. A measure of a fact's view is copied with only that filter added, so it
  aggregates the same raw rows as there: sums, counts, ``COUNT(*)``, ``MAX`` and distinct
  counts alike (nothing is pre-aggregated, so a non-additive aggregate stays exact). A
  combining measure is translated by the normal translator on the union; its measure
  references become ``MEASURE()`` of those copies (placed before it), and each aggregate it
  writes itself is tagged with the one fact whose columns it reads. A selection measure
  (``SWITCH(SELECTEDVALUE(…), "x", [A on fact1], "y", [B on fact2])``) goes through the
  selection planner as on any view; on this view a branch may read any fact of the group and
  a measure reference becomes ``MEASURE()`` of the copy (``slicer_kwargs``).

Exactness. A dimension that reaches every fact a measure reads filters each part as Power
BI's relationships do, so grouped and filtered by such dimensions the measure equals Power
BI. A dimension that reaches only some of them (``channel`` of Sales, for a measure over Sales
and Returns) differs: there the other fact's part is blank in the view, where Power BI shows it
unfiltered (its total repeated). Every measure on the view that has such a dimension states it
(``stated_difference``), naming the dimensions; one with none is exact for every query.

Refused, with the reason: a measure whose facts share no conformed dimension (stays a gap;
``REASON_KEY`` on its mapping row, read by ``unplaced_measures``), and on the view a measure
whose parts cannot be told apart (a measure name two facts define differently, an aggregate
that reads no fact column or columns of two facts) — it is in the view's untranslated list.

Rejected alternatives (``tool-86`` docs): pre-aggregating each fact to the shared grain and
joining the aggregates is exact only at that grain or coarser and wrong for distinct counts;
a ``one_to_many`` join of each fact from a spine of the shared keys is exact by construction
but needs Databricks Runtime 18.1, a single aggregation may read one source only (a base
measure's FILTER on a dimension column would not carry over) and no fact's own dimension
could be a field.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import replace
from typing import TYPE_CHECKING, NamedTuple, TypedDict

from .calendar_rows import FACT_ROW
from .data_classes import MetricViewSpec, TableInfo, TranslationResult
from .emitted_measures import _written
from .multi_fact_builder import (
    CONFORMED,
    MODE_KEY,
    MODES,
    OFF,
    REASON_KEY,
    Layout,
    _Builder,
    _Copy,
    _Group,
    _groups,
    _Join,
    _pbi_name,
    _Refusal,
    _renamed,
    _snake,
    _translate_group,
    enabled,
    mode,
    table_roles,
)
from .multi_fact_projection import (
    arm_columns,
    join_key_dimensions,
    refuse_unknown_identifiers,
    settle,
    spell_all,
    unreadable_reason,
)
from .multi_fact_sql import (
    TAG,
    Arm,
    alias_refs,
    measure_refs,
    source_columns,
    union_sql,
)
from .multi_fact_totals import EmittedNames, RawNames
from .multi_fact_totals import wrap as _with_totals
from .source_layer_binding import quote_uc_name
from .source_template import Names, render

if TYPE_CHECKING:
    from .pipeline import MetricViewPipeline

__all__ = [
    "CONFORMED",
    "MODES",
    "MODE_KEY",
    "OFF",
    "REASON_KEY",
    "enabled",
    "mode",
    "plan",
    "reassemble",
    "set_aside",
    "slicer_kwargs",
]

logger = logging.getLogger(__name__)
_DIMS_SHOWN = 8


# ── Dimensions ─────────────────────────────────────────────────────────────


def _nested_parents(joins: list[_Join]) -> dict[str, str]:
    """Nested join alias -> the top-level alias it hangs off (snowflake dimensions)."""
    out: dict[str, str] = {}
    for j in joins:
        for nested in j.join.get("joins") or []:
            if isinstance(nested, Mapping) and nested.get("name"):
                out[str(nested["name"])] = j.alias
    return out


def _written_dimensions(pipeline: MetricViewPipeline, fact: str) -> set[str] | None:
    """The dimension names the fact's own view writes (the writer drops some of a spec's),
    None when that cannot be read. Written from a copy: the writer edits what it writes.
    """
    try:
        written = _written(
            pipeline._written_yaml(fact, deepcopy(pipeline.all_specs[fact]))
        )
    except Exception:  # noqa: BLE001 — the copy's YAML is only a filter
        logger.debug("[MultiFact] no written view of %s", fact, exc_info=True)
        return None
    return None if written is None else written[1]


def _dimensions(b: _Builder) -> tuple[list[dict], dict[str, set[str]]]:
    """The view's dimensions (every dimension the facts' views write) and the facts each
    reaches."""
    parents = _nested_parents(b.joins)
    staged: list[tuple[str, dict, str, dict[str, str]]] = []
    for fact in b.g.facts:
        written = _written_dimensions(b.p, fact)
        for dim in b.specs[fact].dimensions:
            if written is not None and str(dim.get("name")) not in written:
                continue
            expr = _renamed(str(dim.get("expr") or ""), b.renames[fact])
            cols = {c.lower(): c for c in source_columns(expr)}
            b.used[fact].update({k: b.known[fact].get(k, v) for k, v in cols.items()})
            staged.append((fact, dim, expr, cols))
    dims: list[dict] = []
    reach: dict[str, set[str]] = {}
    by_name: dict[str, str] = {}
    for fact, dim, expr, cols in staged:
        others = [f for f in b.g.facts if f != fact]
        if any(c in b.used[o] for c in cols for o in others):
            expr = f"CASE WHEN source.{TAG} = '{fact}' THEN {expr} END"
        name = str(dim.get("name") or "")
        if name.lower() in by_name:
            if by_name[name.lower()] == expr:
                continue
            new = f"{name}_{_snake(fact)}"
            b.dim_renames[fact][name] = new
            name = new
        by_name[name.lower()] = expr
        facts = set(b.g.facts) if not cols else {fact}
        for alias in alias_refs(expr):
            top = parents.get(alias, alias)
            if top in b.joiners:
                facts &= b.joiners[top]
        reach[name] = facts
        dims.append({**dim, "name": name, "expr": expr})
    return dims, reach


def _rename_windows(measure: TranslationResult, renames: Mapping[str, str]) -> None:
    if not renames or not measure.window_spec:
        return
    specs = (
        measure.window_spec
        if isinstance(measure.window_spec, list)
        else [measure.window_spec]
    )
    renamed = [
        (
            {**w, "order": renames.get(str(w.get("order")), w.get("order"))}
            if isinstance(w, Mapping)
            else w
        )
        for w in specs
    ]
    measure.window_spec = (
        renamed if isinstance(measure.window_spec, list) else renamed[0]
    )


def _difference(facts: set[str], reach: Mapping[str, set[str]]) -> str:
    """The stated difference of a measure that reads ``facts``; "" when every dimension
    reaches all of them (then it equals Power BI for every query)."""
    by_missing: dict[tuple[str, ...], list[str]] = {}
    for dim, reached in sorted(reach.items()):
        missing = tuple(sorted(facts - reached))
        if missing:
            by_missing.setdefault(missing, []).append(dim)
    if not by_missing:
        return ""
    parts = []
    for missing, dims in sorted(by_missing.items()):
        shown = ", ".join(dims[:_DIMS_SHOWN]) + (
            f" and {len(dims) - _DIMS_SHOWN} more" if len(dims) > _DIMS_SHOWN else ""
        )
        parts.append(f"by {shown} the part of {', '.join(missing)} is blank")
    return (
        "multi-fact view: equals Power BI grouped and filtered by dimensions that reach "
        f"{', '.join(sorted(facts))}; "
        + "; ".join(parts)
        + " (those dimensions do not "
        "reach it; Power BI shows that part unfiltered by them)"
    )


def _dimension_rows(aliases: set[str] | None) -> str:
    """The stated difference of a measure that aggregates a conformed dimension's columns
    itself (``MAX(calendar.month)``): it reads them on the facts' rows."""
    if not aliases:
        return ""
    names = ", ".join(sorted(aliases))
    return (
        f"multi-fact view: it aggregates {names} values of the facts' rows (any of them), "
        f"where Power BI reads the rows of {names} in the filter: a row of {names} that no "
        "fact has is left out"
    )


# ── Assembly ───────────────────────────────────────────────────────────────


def _ordered(measures: list[TranslationResult]) -> list[TranslationResult]:
    """Each measure after the measures it reads (a view reads only measures defined earlier)."""
    by_name = {m.measure_name: m for m in measures}
    out: list[TranslationResult] = []
    state: dict[str, int] = {}

    def visit(m: TranslationResult) -> None:
        if state.get(m.measure_name):
            return
        state[m.measure_name] = 1
        for ref in measure_refs(str(m.sql_expr or "")):
            if ref in by_name:
                visit(by_name[ref])
        state[m.measure_name] = 2
        out.append(m)

    for m in measures:
        visit(m)
    return out


def _to_gap(measure: TranslationResult, reason: str) -> TranslationResult:
    return replace(
        measure,
        sql_expr=None,
        is_translatable=False,
        skip_reason=f"multi-fact view: {reason}",
    )


def _table_ref(name: str) -> str:
    return name if "`" in name else quote_uc_name(name)


def _parents(
    fact: str, spec: MetricViewSpec, columns: dict[str, str], via: Mapping[str, str]
) -> tuple[dict[str, str], dict[str, str], list[str]]:
    """For the columns read through a snowflake chain (``via``): the columns kept, the parent
    alias each reads, and the parent's LEFT OUTER joins written inside the arm. A parent the
    fact's view does not keep leaves its column NULL."""
    kept, parents = dict(columns), {}
    joins: dict[str, str] = {}
    for out, parent in via.items():
        join = next((j for j in spec.joins or [] if str(j.get("name")) == parent), None)
        if join is None:
            kept.pop(out, None)
            continue
        on = re.sub(
            r"(?<![\w.`])source\.",
            "f.",
            str(join.get("join_on") or join.get("on") or ""),
            flags=re.IGNORECASE,
        )
        joins.setdefault(
            parent,
            f"LEFT OUTER JOIN {_table_ref(str(join.get('source')))} AS {parent} ON {on}",
        )
        parents[out] = parent
    return kept, parents, list(joins.values())


def _arm(
    fact: str,
    spec: MetricViewSpec,
    columns: Mapping[str, str],
    via: Mapping[str, str] | None = None,
) -> Arm:
    where = str(spec.source_filter or "")
    if where:
        if alias_refs(where):
            raise _Refusal(f"the view filter of {fact} reads a joined table")
        where = where.replace("source.", "f.")
    if FACT_ROW in (spec.derived_source_columns or []) and FACT_ROW in str(
        spec.source_sql or ""
    ):
        # The fact's own view has calendar rows (calendar_rows): the arm reads its fact
        # rows only, or each calendar row would be one more row of that fact here.
        only = f"f.{FACT_ROW} = 1"
        where = f"({where}) AND {only}" if where else only
    kept, parents, joins = _parents(fact, spec, dict(columns), via or {})
    return Arm(
        fact=fact,
        table=_table_ref(str(spec.source_table)),
        query=str(spec.source_sql or ""),
        where=where,
        columns=kept,
        via=parents,
        parents=joins,
    )


def _layout(b: _Builder) -> Layout:
    columns: dict[str, dict[str, str]] = {f: {} for f in b.g.facts}
    order: list[str] = []
    out_name: dict[str, str] = {}
    for fact in b.g.facts:
        for low, own in sorted(b.used[fact].items()):
            out = out_name.setdefault(low, own)
            columns[fact][out] = own
            if out not in order:
                order.append(out)
    via: dict[str, dict[str, str]] = {}
    for j in b.joins:
        order += [k for k in j.keys if k not in order]
        for fact, own_keys in j.own_keys.items():
            for out, col in zip(j.keys, own_keys):
                columns[fact][out] = b.known[fact].get(col.lower(), col)
        for fact, parent in j.via.items():
            for out in j.keys:
                via.setdefault(fact, {})[out] = parent
    return Layout(
        list(b.g.facts),
        list(b.joins),
        columns,
        order,
        dict(b.g.totals),
        via=via,
    )


def _fact_columns(
    pipeline: MetricViewPipeline, bound: Mapping[str, MetricViewSpec], facts: list[str]
) -> dict[str, frozenset[str] | None]:
    """Per fact, the lower-case columns its emitted source has (None: not known). The same
    columns the source column guard checked the fact's items against."""
    exposed = pipeline._exposed_columns()
    have: dict[str, frozenset[str] | None] = {}
    for fact in facts:
        cols = exposed.get(fact)
        if not cols:
            have[fact] = None
            continue
        names = {c.lower() for c in cols}
        spec = bound[fact]
        if spec.source_template and spec.source_sql:
            names |= {c.lower() for c in spec.derived_source_columns}
        have[fact] = frozenset(names)
    return have


def _union(
    layout: Layout,
    specs: Mapping[str, MetricViewSpec],
    tables: Mapping[str, TableInfo],
    names: Names,
    have: Mapping[str, frozenset[str] | None] | None = None,
) -> str:
    """The facts' tagged ``UNION ALL``, with the disconnected tables' totals as columns. A
    column a fact's emitted source lacks is NULL in its arm (``have``, see ``arm_columns``).
    """
    have = have or {}
    arms = [
        _arm(
            f,
            specs[f],
            arm_columns(layout.columns[f], layout.via.get(f, {}), have.get(f)),
            layout.via.get(f),
        )
        for f in layout.facts
    ]
    return _with_totals(union_sql(arms, layout.order), layout.totals, tables, names)


def _combining(b: _Builder, processed: MetricViewSpec) -> list[TranslationResult]:
    """Place the group's combining measures; returns the untranslated ones (with reasons)."""
    names = set(b.g.names)
    by_name = {m.measure_name: m for m in processed.measures if m.sql_expr}
    gaps = [u for u in processed.untranslatable if u.original_name in names]
    for measure in [m for m in processed.measures if m.original_name in names]:
        if not measure.sql_expr:
            gaps.append(measure)
            continue
        saved = (
            dict(b.copies),
            {f: dict(u) for f, u in b.used.items()},
            measure.sql_expr,
        )
        try:
            b.copies[measure.measure_name] = b.copies.get(
                measure.measure_name
            ) or _copy(measure)
            b.place(measure, by_name)
        except _Refusal as refusal:
            b.copies, b.used, measure.sql_expr = saved[0], saved[1], saved[2]
            gaps.append(_to_gap(measure, str(refusal)))
    return gaps


def _add_total_refusals(
    gaps: list[TranslationResult], refusals: Mapping[str, str]
) -> None:
    """Each untranslated measure that is, or reads, a measure whose disconnected total was
    refused gets that reason too (``multi_fact_totals.rewrite``)."""
    for gap in gaps:
        reads = {gap.original_name} | set(
            re.findall(r"(?<![\w'\]])\[([^\]]+)\]", str(gap.dax_expression or ""))
        )
        for name in sorted(reads & set(refusals)):
            reason = (
                refusals[name]
                if name == gap.original_name
                else (f"it reads [{name}]: {refusals[name]}")
            )
            if reason not in (gap.skip_reason or ""):
                gap.skip_reason = "; ".join(x for x in (gap.skip_reason, reason) if x)


def _copy(measure: TranslationResult) -> _Copy:
    return _Copy(measure, set())


class _Built(NamedTuple):
    """A group's view: ``spec`` and ``layout`` are None when no combining measure is written;
    ``reasons`` maps the Power BI name of each combining measure that is in no view to why.
    """

    spec: MetricViewSpec | None
    layout: Layout | None
    reasons: dict[str, str]


def _build(pipeline: MetricViewPipeline, group: _Group) -> _Built:
    b = _Builder(pipeline, group)
    processed = _translate_group(pipeline, group, [j.join for j in b.joins])
    gaps = _combining(b, processed)
    _add_total_refusals(gaps, group.total_refusals)
    names = set(group.names)
    reasons = {
        str(g.original_name): str(g.skip_reason or "")
        for g in gaps
        if g.original_name in names
    }
    if not b.copies:
        return _Built(None, None, reasons)
    dims, reach = _dimensions(b)
    extra, extra_reach = join_key_dimensions(b.joins, b.joiners, dims)
    dims, reach = [*dims, *extra], {**reach, **extra_reach}
    measures: list[TranslationResult] = []
    for entry in b.copies.values():
        m = entry.measure
        own = next(iter(entry.facts)) if len(entry.facts) == 1 else None
        if own is not None:
            _rename_windows(m, b.dim_renames.get(own, {}))
        # A measure that reads only a disconnected table's total is the same on every row.
        total_only = not entry.facts and m.measure_name in b.total_readers
        diff = "; ".join(
            x
            for x in (
                (
                    ""
                    if total_only
                    else _difference(entry.facts or set(group.facts), reach)
                ),
                _dimension_rows(b.dimension_aggregates.get(m.measure_name)),
            )
            if x
        )
        if diff:
            m.stated_difference = "; ".join(x for x in (m.stated_difference, diff) if x)
        measures.append(m)
    layout = _layout(b)
    dims, measures = spell_all(dims, measures, layout.order)
    params: dict[str, dict] = {}
    texts = " ".join(str(m.sql_expr or "") for m in measures)
    for spec in [*b.specs.values(), processed]:
        for p in spec.parameters or []:
            if p.get("name") and str(p["name"]) in texts:
                params.setdefault(str(p["name"]), dict(p))
    first = b.specs[group.facts[0]]
    spec = MetricViewSpec(
        fact_table_key=group.key,
        source_table=first.source_table,
        view_name=group.key,
        comment="",
        joins=[dict(j.join) for j in b.joins],
        dimensions=dims,
        measures=_ordered(measures),
        untranslatable=gaps,
        source_sql=_union(layout, b.specs, pipeline.mquery_tables, RawNames()),
        parameters=list(params.values()),
    )
    spec.fact_columns = sorted(
        {TAG, *layout.order, *layout.totals} | {c.lower() for c in layout.order}
    )
    spec.derived_source_columns = sorted(layout.totals)
    spec.dimension_notes = [
        f"Combined source of {', '.join(group.facts)}: UNION ALL of their rows, {TAG} names "
        "each row's fact and every aggregate reads its own fact's rows only. A dimension "
        "that reaches only some facts leaves the others' part blank (each measure states it)."
    ]
    spec.comment = (
        f"{group.key.upper()} — UC Metric View over {', '.join(group.facts)}\n"
        + spec.dimension_notes[0]
    )
    # The writer's check, as the other views get it: a view with no combining measure
    # written is no view (its measures stay in no view, with the reason).
    # A name the combined source does not have (an unresolved DAX variable) is refused here,
    # not by the warehouse: as the view's only measure it would leave healing nothing to deploy.
    # A slicer or what-if parameter is a name the view declares, not a column.
    reasons.update(
        refuse_unknown_identifiers(
            spec, names, {TAG, *layout.order, *layout.totals, *params}
        )
    )
    reasons.update(settle(pipeline, group.key, spec, names))
    if not any(m.original_name in names for m in spec.measures):
        return _Built(None, None, reasons)
    return _Built(spec, layout, reasons)


def plan(pipeline: MetricViewPipeline) -> None:
    """Option ``multi_fact_views``: add one combined view per group of facts that measures
    over several facts connect. Off: does nothing."""
    pipeline.multi_fact_groups = {}
    pipeline.multi_fact_layouts = {}
    if not enabled(pipeline.config):
        return
    roles = table_roles(pipeline)
    groups, refused = _groups(pipeline, roles.facts)
    for group in groups:
        group.disconnected = set(roles.disconnected)
    # A refused measure a fact's view keeps as untranslated keeps that view's reason (the
    # facts' views are not changed); the run's limitations say why it got no combined view.
    views: dict[str, object] = {}
    for group in groups:
        try:
            built = _build(pipeline, group)
        except Exception as e:  # noqa: BLE001 — never break generation
            logger.warning("[MultiFact] %s skipped: %s", group.key, e, exc_info=True)
            built = _Built(None, None, {})
            generic = f"multi-fact view: {group.key} could not be built ({e})"
        else:
            generic = "multi-fact view: no measure of the group could be placed"
        if built.spec is None or built.layout is None:
            # No view: each measure of the group says why it is in none (no empty view is
            # generated, and none is listed with measures it does not have).
            for row in group.rows:
                name = _pbi_name(row)
                reason = built.reasons.get(name, generic)
                row[REASON_KEY] = reason
                refused[name] = reason
            pipeline.multi_fact_groups.pop(group.key, None)
            continue
        spec, layout = built.spec, built.layout
        pipeline.all_specs[group.key] = spec
        pipeline.multi_fact_layouts[group.key] = layout
        views[group.key] = {
            "facts": list(group.facts),
            "measures": [m.original_name for m in spec.measures],
            "untranslated": {
                u.original_name: u.skip_reason for u in spec.untranslatable
            },
        }
    if views or refused:
        pipeline._limitations["multi_fact_views"] = {
            "views": views,
            "refused": dict(refused),
            # Tables with a view of their own read as dimensions, not facts, by the grouping.
            "dimensions": dict(sorted(roles.dimensions.items())),
            # Tables related to nothing: their aggregates are totals (multi_fact_totals).
            "disconnected": sorted(roles.disconnected),
        }


class SlicerKwargs(TypedDict, total=False):
    """The selection planner's arguments for a multi-fact view (``plan_view``)."""

    group_facts: set[str]
    measure_ref: Callable[[str], str | None]


def slicer_kwargs(pipeline: object, table_key: str) -> SlicerKwargs:
    """What the selection planner needs on a multi-fact view: the group's facts (a branch may
    read any of them) and how a measure reference is read (``MEASURE()`` of the copy of a
    measure a fact's view translates). Empty for any other view."""
    facts = (getattr(pipeline, "multi_fact_groups", None) or {}).get(table_key)
    if not facts:
        return SlicerKwargs()
    specs: Mapping[str, MetricViewSpec] = getattr(pipeline, "all_specs", {}) or {}

    def measure_ref(name: str) -> str | None:
        for fact in facts:
            spec = specs.get(fact)
            for m in spec.measures if spec is not None else []:
                if m.sql_expr and name in (m.original_name, m.measure_name):
                    return f"MEASURE({m.measure_name})"
        return None

    return SlicerKwargs(group_facts=set(facts), measure_ref=measure_ref)


# ── Emit: the source and joins from the facts' emitted views ───────────────


@contextmanager
def set_aside(pipeline: MetricViewPipeline) -> Iterator[dict[str, MetricViewSpec]]:
    """Keep the multi-fact views out of the source-layer binding (they read no table of their
    own: their source is the union of the facts' emitted sources)."""
    keys = list(getattr(pipeline, "multi_fact_layouts", None) or {})
    aside = {k: pipeline.all_specs.pop(k) for k in keys if k in pipeline.all_specs}
    try:
        yield aside
    finally:
        pipeline.all_specs.update(aside)


def _sources(emitted: Mapping[str, MetricViewSpec]) -> dict[str, str]:
    """Table -> its emitted view's source when that is a table or view name (read mode:
    the source view), for the totals of the tables related to nothing."""
    return {
        k: str(s.source_table)
        for k, s in emitted.items()
        if s.source_table and not s.source_sql and not k.startswith("multi_fact_")
    }


def _wrapped(
    spec: MetricViewSpec,
    union: str,
    joins: list[dict],
    views: Mapping[str, str],
) -> str:
    """The rebuilt union, inside the query a later pass built around the planned one (the
    calendar rows: ``source_template.py``), so the columns that query adds
    (``_kasal_fact_row``, ``_kasal_calendar_key``) stay in the source the measures read.
    """
    if not spec.source_template:
        return union
    sources = {str(j.get("name")): str(j.get("source")) for j in joins}
    return render(spec, f"(\n{union}\n) _kasal_union", sources, views)


def _drop_empty(pipeline: MetricViewPipeline, key: str, gaps: list) -> None:
    """A combined view left with no measure (a join its measures read was dropped at emit):
    no view, not listed; its untranslated measures are in no view, each with its reason.
    """
    pipeline.all_specs.pop(key, None)
    pipeline.multi_fact_layouts.pop(key, None)
    pipeline.multi_fact_groups.pop(key, None)
    limitations = pipeline._limitations.get("multi_fact_views")
    views = limitations.get("views") if isinstance(limitations, dict) else None
    if isinstance(views, dict):
        views.pop(key, None)
    pipeline.unplaced.extend((key, measure) for measure in gaps)


def reassemble(
    pipeline: MetricViewPipeline,
    aside: Mapping[str, MetricViewSpec],
    emitted: Mapping[str, MetricViewSpec] | None,
) -> dict[str, MetricViewSpec]:
    """The emit specs with each multi-fact view rebuilt on what its facts' views emit: the
    union reads each fact's emitted source (a source-layer view in read mode), and each join
    the emitted dimension source. A join no fact keeps is dropped with what reads it."""
    out = dict(emitted or {})
    layouts: Mapping[str, Layout] = getattr(pipeline, "multi_fact_layouts", {}) or {}
    for key, spec in aside.items():
        layout = layouts[key]
        bound = {f: out.get(f) or pipeline.all_specs[f] for f in layout.facts}
        # The view's own joins: a later pass may have rewritten one (the calendar rows read
        # the calendar join on their key column).
        own = {str(x.get("name")): x for x in spec.joins or []}
        joins, dropped = [], set()
        for j in layout.joins:
            sources = [
                str(e.get("source"))
                for f, alias in j.original.items()
                for e in bound[f].joins or []
                if e.get("name") == alias
            ]
            # Reached only through chains: no fact joins it itself, so its source is the one
            # the plan read (a fact of the group joined it before the emit).
            chain_only = all(f in j.via for f in j.own_keys)
            if not sources and chain_only and j.join.get("source"):
                sources = [str(j.join["source"])]
            if sources:
                joins.append({**own.get(j.alias, j.join), "source": sources[0]})
            else:
                dropped.add(j.alias)
        dims = [
            d for d in spec.dimensions if not (alias_refs(str(d.get("expr"))) & dropped)
        ]
        have = _fact_columns(pipeline, bound, layout.facts)
        measures, gaps = [], list(spec.untranslatable)
        for m in spec.measures:
            why = (
                "it reads a dimension no fact's view keeps"
                if alias_refs(str(m.sql_expr or "")) & dropped
                else unreadable_reason(str(m.sql_expr or ""), have)
            )
            if why:
                gaps.append(_to_gap(m, why))
            else:
                measures.append(m)
        if not measures:
            _drop_empty(pipeline, key, gaps)
            out.pop(key, None)
            continue
        try:
            source_sql = _wrapped(
                spec,
                _union(
                    layout,
                    bound,
                    pipeline.mquery_tables,
                    EmittedNames(_sources(out)),
                    have,
                ),
                joins,
                _sources(out),
            )
        except _Refusal as refusal:
            logger.warning("[MultiFact] %s keeps its planned source: %s", key, refusal)
            source_sql = spec.source_sql
        out[key] = replace(
            spec,
            joins=joins,
            dimensions=dims,
            measures=measures,
            untranslatable=gaps,
            source_sql=source_sql,
            source_filter="",
        )
    return out
