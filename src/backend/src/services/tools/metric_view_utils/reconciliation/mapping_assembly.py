"""Reconciliation mappings for the metric views a verify-numbers cycle actually deployed.

The generator's own mapping files are review drafts (``pbi_fact_table: TODO``, no time dimension,
the view named ``mv_<table>`` while the deployer creates ``<table>``), so the reconciliation could
not load them. This module builds a mapping per deployed view from what the run already knows:

- ``ucmv_table``: the view the deployer created.
- ``measures``: every DAX-translated measure of the view (``resolved_measures_by_table``), compared
  with the Power BI measure it came from (``original_name``, ``pbi_kind: direct``); every base
  measure (one aggregate over one fact column) against Power BI aggregating the same column
  (``pbi_kind: raw_column``).
- ``time_dimension``: the first period dimension of the view (``fiscper``, ``calmonth``, ...). On a
  join (``dim_calendar.fiscper``) the Power BI table is the joined table (``join_key_map`` alias),
  which the reconciliation reaches through the model relationship.
- ``default_dimension``: a second dimension, preferring company / country / plant / region.

The Power BI column is taken to have the metric view's column name. Where the model renames it, the
comparison of that view fails and names the column, and crew 4 fixes the mapping. A view without a
period dimension, a second dimension or a translated measure gets no mapping; the reason is
returned so the run names it.

Pure functions: no I/O.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass

import yaml

from ..filter_reach import filter_reach
from ..raw_fields import RawMap, as_list, as_map
from ..utils import to_snake_case
from . import time_shift

_COLUMN_REF = re.compile(r"^\s*`?([A-Za-z_]\w*)`?\.`?([A-Za-z_]\w*)`?\s*$")
# Period columns whose values are period keys (YYYYNNN / YYYYMM), month grain.
_PERIOD_NAMES = (
    "fiscper",
    "calmonth",
    "fiscal_period",
    "period",
    "yearmonth",
    "month_id",
)
# Dimensions to compare by, best first: few members, present on most facts.
_PREFERRED_DIMENSIONS = ("comp_code", "company", "country", "plant", "region", "market")


def alias_tables(join_key_map: Mapping[str, object]) -> dict[str, str]:
    """``{join alias: Power BI table}`` from the pipeline config's ``join_key_map``."""
    out: dict[str, str] = {}
    for table, raw in join_key_map.items():
        alias = str(as_map(raw).get("alias") or "")
        if alias:
            out[alias] = str(table)
    return out


def _source_leaf(source: object) -> str:
    """The unqualified, lower-case name of a join's source table; "" for a query."""
    text = str(source or "").strip()
    if not text or any(ch.isspace() for ch in text):
        return ""
    return text.split(".")[-1].strip("`").lower()


def view_aliases(
    spec: RawMap,
    aliases: Mapping[str, str],
    joined: object = None,
    relationships: object = None,
) -> dict[str, str]:
    """``{join alias: Power BI table}`` for ONE deployed view, read from its joins.

    The run-wide ``alias_tables`` map has one table per alias, so two tables that share an
    alias (``dim_plant`` for both ``C_Dim_Plant`` and ``Dim_Plant``) resolve to whichever
    came last. The deployed YAML names the table each join really reads: its source is the
    table's source view (``src_c_dim_plant``) or the table itself. A join whose source names
    exactly one known table (the pipeline config's tables, the relationship list's) takes
    that table; any other keeps the run-wide alias."""
    tables: set[str] = set(aliases.values()) | {str(t) for t in as_map(joined)}
    for rel in as_list(relationships):
        for key in ("from_table", "to_table"):
            if as_map(rel).get(key):
                tables.add(str(as_map(rel)[key]))
    by_leaf: dict[str, set[str]] = {}
    for table in tables:
        snake = to_snake_case(table)
        for leaf in {table.lower(), snake, f"src_{snake}"}:
            by_leaf.setdefault(leaf, set()).add(table)
    for table, raw in as_map(joined).items():
        leaf = _source_leaf(as_map(raw).get("source_table"))
        if leaf:
            by_leaf.setdefault(leaf, set()).add(str(table))
    out = dict(aliases)
    for raw in as_list(spec.get("joins")):
        join = as_map(raw)
        candidates = by_leaf.get(_source_leaf(join.get("source")), set())
        if join.get("name") and len(candidates) == 1:
            out[str(join["name"])] = next(iter(candidates))
    return out


#: The line the generator writes for a PBI fact it could not determine (its ``pbi_ucmv_mapping``
#: draft): such a draft has no comparable fact, so it is not compared.
_UNFILLED_DRAFT = re.compile(r"^\s*pbi_fact_table:\s*TODO\b", re.MULTILINE)


def draft_reason(mapping: object) -> str:
    """Why a mapping text the generator produced is not compared ("" when it may be)."""
    if isinstance(mapping, str) and _UNFILLED_DRAFT.search(mapping):
        return "a draft mapping (its PBI fact table is TODO); not compared"
    return ""


def mapping_fits_view(mapping: object, yaml_text: object) -> str:
    """Why a supplied mapping does not fit the deployed view, "" when it does: every view
    column it names (the compared dimension, the period) must be a dimension of the view.
    A mapping written for an earlier version of the view (a dimension renamed, now read
    through a join under another name) otherwise fails the comparison with a bare
    ``KeyError``."""
    try:
        spec = as_map(yaml.safe_load(str(yaml_text or "")))
    except yaml.YAMLError:
        return "the YAML does not parse"
    names = {str(as_map(d).get("name")) for d in as_list(spec.get("dimensions"))}
    raw = as_map(mapping)
    td = as_map(raw.get("time_dimension"))
    wanted = [
        str(as_map(d).get("ucmv_column") or k)
        for k, d in as_map(raw.get("dimensions")).items()
    ]
    ucmv_td = as_map(td.get("ucmv"))
    if ucmv_td.get("name"):
        wanted.append(str(ucmv_td["name"]))
    missing = sorted({w for w in wanted if w not in names})
    if missing:
        return (
            f"the supplied mapping names {', '.join(missing)}, which the deployed view "
            "has no dimension for"
        )
    return ""


def _dimensions(
    spec: RawMap, fact: str, aliases: Mapping[str, str]
) -> list[tuple[str, str, str]]:
    """``(dimension, Power BI table, column)`` for each plain column dimension of the view."""
    out: list[tuple[str, str, str]] = []
    for raw in as_list(spec.get("dimensions")):
        dim = as_map(raw)
        match = _COLUMN_REF.match(str(dim.get("expr") or ""))
        if not match or not dim.get("name"):
            continue
        alias, column = match.groups()
        table = fact if alias == "source" else aliases.get(alias)
        if table:
            out.append((str(dim["name"]), table, column))
    return out


def _fact_key(spec: RawMap, alias: str, column: str) -> str:
    """The fact column a join matches ``alias.column`` with (``source.fiscper = cal.fiscper``),
    "" when the join is not that one equality."""
    for raw in as_list(spec.get("joins")):
        join = as_map(raw)
        if str(join.get("name") or "") != alias:
            continue
        on = str(join.get("on") or "")  # the emitter quotes "on"
        match = re.fullmatch(
            rf"\s*source\.`?(\w+)`?\s*=\s*`?{re.escape(alias)}`?\.`?{re.escape(column)}`?\s*"
            rf"|\s*`?{re.escape(alias)}`?\.`?{re.escape(column)}`?\s*=\s*source\.`?(\w+)`?\s*",
            on,
            re.IGNORECASE,
        )
        if match:
            return match.group(1) or match.group(2)
    return ""


def _period(dims: list[tuple[str, str, str]]) -> tuple[str, str, str] | None:
    for candidate in _PERIOD_NAMES:
        for dim in dims:
            if dim[2].lower() == candidate or dim[0].lower() == candidate:
                return dim
    return None


# A base measure: one aggregate over one fact column, optionally COALESCE(col, 0).
_BASE = re.compile(
    r"^\s*(SUM|AVG|MIN|MAX|COUNT)\s*\(\s*(DISTINCT\s+)?(COALESCE\s*\(\s*)?"
    r"source\.`?([A-Za-z_]\w*)`?\s*(,\s*0(?:\.0+)?\s*\))?\s*\)\s*$",
    re.IGNORECASE,
)
_PBI_AGGREGATION = {
    "SUM": "Sum",
    "AVG": "Average",
    "MIN": "Min",
    "MAX": "Max",
    "COUNT": "Count",
}


def is_column_aggregate(expr: object) -> bool:
    """Whether a measure is one aggregate over one fact column (``SUM(source.x)``): a column
    sum the model has no measure for, as opposed to a translated Power BI measure."""
    return bool(_BASE.match(str(expr or "")))


def _base_measures(spec: RawMap, table_key: str, taken: set[str]) -> list[RawMap]:
    """Measures that aggregate one fact column (``SUM(source.x)``) have no Power BI measure,
    but Power BI can aggregate the same column itself: compared as ``raw_column``."""
    out: list[RawMap] = []
    for raw in as_list(spec.get("measures")):
        m = as_map(raw)
        name = str(m.get("name") or "")
        match = _BASE.match(str(m.get("expr") or ""))
        if not name or name in taken or not match:
            continue
        func, distinct, coalesce, column, _zero = match.groups()
        aggregation = "DistinctCount" if distinct else _PBI_AGGREGATION[func.upper()]
        entry: dict[str, object] = {
            "ucmv_measure": name,
            "pbi_kind": "raw_column",
            "pbi_column": f"{table_key}[{column}]",
            "pbi_aggregation": aggregation,
            "value_format": "raw_number",
            "tolerance": {"kind": "absolute", "value": 0.001},
        }
        if coalesce:
            entry["null_equals_zero"] = (
                True  # COALESCE(x, 0): 0 where Power BI shows blank
            )
        out.append(entry)
    return out


def _measures(spec: RawMap, resolved: object) -> list[RawMap]:
    in_view = {str(as_map(m).get("name")) for m in as_list(spec.get("measures"))}
    out: list[RawMap] = []
    for raw in as_list(resolved):
        m = as_map(raw)
        name, original = str(m.get("measure_name") or ""), str(
            m.get("original_name") or ""
        )
        # A prior-year helper has no Power BI measure of its own (prior_year_mixed.py).
        if m.get("helper_of"):
            continue
        if name not in in_view:
            continue
        option = _switch_option(name, m)
        if option is not None:
            out.append(option)
        elif m.get("dax_expression") and original:
            out.append(
                {
                    "ucmv_measure": name,
                    "pbi_kind": "direct",
                    "pbi_measure": original,
                    "value_format": "raw_number",
                    "tolerance": {"kind": "absolute", "value": 0.001},
                }
            )
    return out


def _switch_option(name: str, row: RawMap) -> RawMap | None:
    """The mapping entry of a measure that is one option of a Power BI SWITCH measure, None
    for any other measure.

    Such a measure has no Power BI measure of its own: it is the parent measure with the
    selector set to its option. Compared against the parent without the selector, Power BI
    answers blank or another option. Where the option is not known (several selectors, a
    measure that depends on which dimension is filtered) the measure is not compared."""
    kind = str(row.get("pbi_kind") or "")
    source = as_map(next(iter(as_list(row.get("pbi_sources"))), None))
    selector = (
        "switch_selector_table",
        "switch_selector_column",
        "switch_selector_value",
    )
    if (
        kind == "switch"
        and source.get("pbi_measure")
        and all(source.get(key) not in (None, "") for key in selector)
    ):
        return {
            "ucmv_measure": name,
            "pbi_kind": "switch",
            "pbi_measure": source["pbi_measure"],
            **{key: source[key] for key in selector},
            "value_format": "raw_number",
            "tolerance": {"kind": "absolute", "value": 0.001},
        }
    if kind in ("switch", "unresolved", "dimension_conditional", "slicer_parameter"):
        return {
            "ucmv_measure": name,
            "pbi_kind": "unresolved",
            "raw_hint": "one option of a Power BI SWITCH measure; its selector is not known",
        }
    return None


_FILTER_CLAUSE = re.compile(r"FILTER\s*\(\s*WHERE\b(.*)\)", re.IGNORECASE | re.DOTALL)
_FILTERED_COLUMN = re.compile(
    r"(?:\bsource\.)?`?\b([A-Za-z_]\w*)`?\s*(?:=|<>|!=|<|>|\b(?:NOT\s+)?IN\b|\bLIKE\b|\bIS\b)",
    re.IGNORECASE,
)


def _filtered_fact_columns(spec: RawMap) -> set[str]:
    """Fact columns the view's measures filter on (``FILTER (WHERE version = '0000')``)."""
    columns: set[str] = set()
    for raw in as_list(spec.get("measures")):
        clause = _FILTER_CLAUSE.search(str(as_map(raw).get("expr") or ""))
        if clause:
            columns.update(c.lower() for c in _FILTERED_COLUMN.findall(clause.group(1)))
    return columns


def _default_dimension(
    spec: RawMap, table_key: str, others: list[tuple[str, str, str]]
) -> tuple[str, str, str]:
    """The dimension to compare by: company / country / plant / region when the view has
    one, and never a fact column its measures filter on while another dimension exists.

    A DAX measure that sets ``Fact[version] = "0000"`` returns its value on every version
    row; the metric view's FILTER returns it on the "0000" row only. Compared by that column
    such a measure differs on every other row although it is translated correctly."""
    filtered = _filtered_fact_columns(spec)

    def on_filtered_column(dim: tuple[str, str, str]) -> bool:
        return dim[1] == table_key and dim[2].lower() in filtered

    def preference(dim: tuple[str, str, str]) -> int:
        name = dim[0].lower()
        return next(
            (i for i, want in enumerate(_PREFERRED_DIMENSIONS) if want in name),
            len(_PREFERRED_DIMENSIONS),
        )

    return min(others, key=lambda dim: (on_filtered_column(dim), preference(dim)))


def _time_shifted(
    spec: RawMap,
    measures: list[RawMap],
    resolved: object,
    filters: FactFilters | None,
    relationships: object,
    joined: object,
) -> RawMap:
    """Mark the prior-year measures of a view and give them their time dimension
    (``time_shift.py``). Where Power BI cannot be grouped by the measure's calendar they
    are taken out of ``measures`` and listed under ``not_compared``."""
    names, order = time_shift.shifted_measures(spec)
    marked = [m for m in measures if str(m.get("ucmv_measure")) in names]
    if not marked:
        return {}
    dimension = time_shift.shifted_time_dimension(
        spec, order, resolved, names, relationships, joined
    )
    if dimension is not None and (
        filters is None or filters.reach(str(dimension["pbi_table"]))
    ):
        for measure in marked:
            if isinstance(measure, dict):
                measure["time_shifted"] = True
        return {"shifted_time_dimension": dimension}
    measures[:] = [m for m in measures if m not in marked]
    return {
        "not_compared": {
            str(m["ucmv_measure"]): time_shift.NOT_COMPARABLE for m in marked
        }
    }


@dataclass(frozen=True)
class FactFilters:
    """Which tables filter a fact in Power BI. ``reachable`` (from the full relationship
    list): the tables whose filter reaches it over active relationships. Without that list,
    ``blocked``: the tables its relationship to is inactive."""

    reachable: frozenset[str] | None = None
    blocked: frozenset[str] = frozenset()

    def reach(self, table: str) -> bool:
        if self.reachable is not None:
            return table in self.reachable
        return table not in self.blocked


def fact_filters(
    fact: str, relationships: object, inactive_relationships: object = None
) -> FactFilters | None:
    """The tables that filter ``fact`` in Power BI, None when no relationship is known.

    A filter travels from the one side to the many side of an active relationship, across
    several of them (geography -> plant -> fact). A table related to the fact only by an
    inactive relationship, or by none (a selector table, a "dummy" calendar), does not
    filter it: grouped by such a table, Power BI returns the same total on every row."""
    rels = [as_map(r) for r in as_list(relationships)]
    if rels:
        return FactFilters(reachable=filter_reach(fact, rels))
    blocked = {
        str(as_map(r).get("to_table") or "")
        for r in as_list(inactive_relationships)
        if str(as_map(r).get("from_table") or "") == fact
    }
    return FactFilters(blocked=frozenset(blocked)) if blocked else None


def _comparable(
    spec: RawMap,
    fact: str,
    dims: list[tuple[str, str, str]],
    filters: FactFilters | None,
) -> list[tuple[str, str, str]]:
    """The dimensions Power BI can be grouped by for this fact. One on a table that does
    not filter the fact is compared on the fact's own join key when it is that key
    (``source.comp_code = geo.comp_code``), and left out otherwise."""
    if filters is None:
        return dims
    usable: list[tuple[str, str, str]] = []
    for dim in dims:
        if dim[1] == fact or filters.reach(dim[1]):
            usable.append(dim)
            continue
        fact_key = _fact_key(spec, _alias_of(spec, dim), dim[2])
        if fact_key:
            usable.append((dim[0], fact, fact_key))
    return usable


@dataclass(frozen=True)
class DatePeriod:
    """A period taken from a date column of the fact: the view's dimension, and the
    calendar table and period column Power BI is grouped by."""

    dimension: tuple[str, str, str]
    pbi_table: str
    pbi_column: str


def _loose(name: object) -> str:
    return re.sub(r"[^a-z0-9]", "", str(name).lower())


def _date_period(
    fact: str, dims: list[tuple[str, str, str]], relationships: object
) -> DatePeriod | None:
    """A period for a view that has no period column but a date the model relates to a
    calendar. The calendar must have a period column (one another relationship ends on:
    ``Fact[fiscper] -> Calendar[fiscper]``), and the view a dimension on the fact's date.
    """
    rels = [as_map(r) for r in as_list(relationships)]
    period_columns: dict[str, str] = {}
    for rel in rels:
        column = str(rel.get("to_column") or "")
        if column.lower() in _PERIOD_NAMES:
            period_columns.setdefault(str(rel.get("to_table") or ""), column)
    for rel in rels:
        calendar = str(rel.get("to_table") or "")
        if (
            rel.get("is_active") is False
            or str(rel.get("from_table") or "") != fact
            or calendar not in period_columns
        ):
            continue
        key = _loose(rel.get("from_column"))
        for dim in dims:
            if dim[1] == fact and _loose(dim[2]) == key:
                return DatePeriod(dim, calendar, period_columns[calendar])
    return None


def _alias_of(spec: RawMap, period: tuple[str, str, str]) -> str:
    """The join alias the period dimension reads (``cal`` in ``cal.fiscper``), "" for source."""
    for raw in as_list(spec.get("dimensions")):
        dim = as_map(raw)
        if str(dim.get("name") or "") == period[0]:
            match = _COLUMN_REF.match(str(dim.get("expr") or ""))
            if match and match.group(1) != "source":
                return match.group(1)
    return ""


def assemble_mapping(
    table_key: str,
    yaml_text: str,
    resolved: object,
    view_fqn: str,
    aliases: Mapping[str, str],
    model: Mapping[str, object],
    filters: FactFilters | None = None,
    relationships: object = None,
    joined: object = None,
    pbi_fact: str | None = None,
) -> tuple[RawMap | None, str]:
    """One mapping for a deployed view, or ``(None, reason)``. ``joined`` is the pipeline
    config's ``join_key_map`` (the columns of each joined table). ``pbi_fact`` is the Power BI
    table the view's PBI side is bound to: a combined (two-fact) view is bound to one of its
    facts, and its plain column aggregates are not compared (their column may be the other
    fact's)."""
    fact = pbi_fact or table_key
    try:
        spec = as_map(yaml.safe_load(yaml_text))
    except yaml.YAMLError:
        return None, "the YAML does not parse"
    aliases = view_aliases(spec, aliases, joined, relationships)
    measures = _measures(spec, resolved)
    if pbi_fact is None:
        measures += _base_measures(
            spec, table_key, {str(m["ucmv_measure"]) for m in measures}
        )
    if not any(m.get("pbi_kind") != "unresolved" for m in measures):
        return (
            None,
            "no measure to compare (neither DAX-translated nor a plain column aggregate)",
        )
    dims = _comparable(spec, fact, _dimensions(spec, fact, aliases), filters)
    period = _period(dims)
    by_date = None if period else _date_period(fact, dims, relationships)
    if by_date is not None:
        period = by_date.dimension
    if period is None:
        return (
            None,
            "no period dimension (fiscper, calmonth, ...); set time_dimension by hand",
        )
    others = [d for d in dims if d[0] != period[0]]
    if not others:
        return None, "no second dimension to compare by"
    default = _default_dimension(spec, fact, others)
    time_dimension: dict[str, object] = {
        "grain": "month",
        "ucmv": {"mode": "column", "name": period[0]},
        "pbi_column": period[2],
    }
    alias = _alias_of(spec, period)
    # The fact's own join key filters the fact in Power BI whatever the relationships; the
    # joined table filters it only through an active relationship (a "dummy" calendar does not).
    fact_key = _fact_key(spec, alias, period[2]) if alias else ""
    if by_date is not None:
        # The view has a date, the model a calendar it is related to: the metric view's
        # date becomes the period key, Power BI is grouped by the calendar's period.
        time_dimension["ucmv"] = {
            "mode": "column",
            "name": period[0],
            "period_format": "date_to_fiscper",
        }
        time_dimension["pbi_column"] = by_date.pbi_column
        time_dimension["pbi_table"] = by_date.pbi_table
    elif fact_key:
        time_dimension["pbi_column"] = fact_key
    elif period[1] != fact:
        time_dimension["pbi_table"] = period[1]
    shifted = _time_shifted(spec, measures, resolved, filters, relationships, joined)
    if not any(m.get("pbi_kind") != "unresolved" for m in measures):
        return None, time_shift.NOT_COMPARABLE
    return {
        **shifted,
        "binding": {
            "ucmv_table": view_fqn,
            "pbi_semantic_model_id": model.get("dataset_id"),
            "pbi_workspace_id": model.get("workspace_id"),
            "pbi_fact_table": fact,
            "default_dimension": default[0],
        },
        "time_dimension": time_dimension,
        "dimensions": {
            default[0]: {
                "ucmv_column": default[0],
                "pbi_dim_table": default[1],
                "pbi_dim_column": default[2],
            }
        },
        "measures": measures,
    }, ""


def assemble_mappings(
    yaml_specs: Mapping[str, object],
    resolved_by_table: Mapping[str, object],
    view_fqns: Mapping[str, str],
    join_key_map: Mapping[str, object],
    model: Mapping[str, object],
    relationships: object = None,
    inactive_relationships: object = None,
    pbi_fact_by_view: Mapping[str, str] | None = None,
) -> tuple[dict[str, RawMap], dict[str, str]]:
    """Mappings for every view in ``view_fqns`` (``{table key: deployed view}``), and why the
    others have none. ``relationships`` is the model's relationship list (with ``is_active``);
    without it ``inactive_relationships`` (the generator's limitations) is the next best.
    ``pbi_fact_by_view`` binds a combined view to the Power BI fact table it is compared on.
    """
    aliases = alias_tables(join_key_map)
    mappings: dict[str, RawMap] = {}
    gaps: dict[str, str] = {}
    for key, fqn in view_fqns.items():
        pbi_fact = (pbi_fact_by_view or {}).get(key) or None
        mapping, reason = assemble_mapping(
            key,
            str(yaml_specs.get(key) or ""),
            resolved_by_table.get(key),
            fqn,
            aliases,
            model,
            fact_filters(pbi_fact or key, relationships, inactive_relationships),
            relationships,
            join_key_map,
            pbi_fact=pbi_fact,
        )
        if mapping is None:
            gaps[key] = reason
        else:
            mappings[key] = mapping
    return mappings, gaps
