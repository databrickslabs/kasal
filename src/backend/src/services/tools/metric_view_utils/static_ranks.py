"""Ranks of a dimension's members, computed in the view's source (option ``static_ranks``).

Off (the default), a rank over a dimension is a gap: a metric view ranks the rows of a query, not the
members of a dimension. On, for each ``RANKX(ALL(Dim...), [M])`` whose ranked measure is a plain aggregate
of the view's fact:

* the source gets a rank attribute per (dimension, ranked measure, order, ties) (``static_rank_sql``);
  the dimension's member is exposed too, so the grain can be read;
* the rank measure is ``MIN(source.<attribute>)``, a measure that is exact only at the member's grain;
* a measure that keeps its value where the rank holds (``IF``, ``CALCULATE(... FILTER)``,
  ``SUMX(FILTER)``) is its aggregate with the rank in each ``FILTER`` (``static_rank_filters``).

Every such measure is marked with ``stated_difference``: the rank is over all data, so it does not react to
the query's filters. Anything else that reads a rank stays a gap, with the reason named.

The pass mutates the specs in place and records what it built under ``limitations["static_ranks"]``.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field

from src.utils.sql_compose import SQL, Identifier

from .data_classes import MetricViewSpec, TranslationResult
from .source_template import select_all_from
from .static_rank_filters import (
    filter_aggregates,
    foreign_aliases,
    has_aggregate,
    rename_source,
)
from .static_rank_shapes import (
    OPTION,
    DimensionArg,
    RankReader,
    RankShape,
    flag,
    parse_rank,
    parse_reader,
)
from .static_rank_sql import AGG_ALIAS, RankJoin, RankRelation, compose_source
from .utils import spark_sql_compat, to_snake_case
from .yaml_scalars import uc_yaml_name

RANK_TEXT = (
    "rank over all data; does not react to the query's filters — equals Power BI only when "
    "no other filter is active"
)
#: The category a rank or a measure that reads one carries: the emitter files it with the DAX measures.
CATEGORY = "static_rank"
_ON = re.compile(r"^\s*source\.(\w+)\s*=\s*(\w+)\.(\w+)\s*$")
_FACT_FILTER_ALIAS = "_rk_f"


@dataclass(frozen=True)
class _Member:
    """The dimension's members: the column they are, how the fact reaches them, and the view's name
    for them (the dimension a reader groups by to read the rank's grain)."""

    column: str
    join: RankJoin | None
    name: str
    expr: str


@dataclass
class _Attribute:
    """One rank attribute and the measures that read it."""

    relation: RankRelation
    dimension: str
    measure: str
    member: _Member
    scope: str | None
    other_branches: int
    readers: list[str] = field(default_factory=list)


def enabled(config: Mapping[str, object] | None) -> bool:
    """Whether the option is on. An unreadable value is refused (``ValueError``)."""
    return flag((config or {}).get(OPTION))


def _find(measures: list[TranslationResult], original: str) -> TranslationResult | None:
    wanted = original.lower()
    for measure in measures:
        if str(measure.original_name or "").lower() == wanted:
            return measure
    return None


def _view_join(spec: MetricViewSpec, table: str) -> dict | None:
    wanted = table.lower()
    for join in spec.joins:
        name = str(join.get("name") or "").lower()
        short = str(join.get("source") or "").split(".")[-1].lower()
        if wanted in (name, short):
            return join
    return None


_PLAIN_COLUMN = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def _resolve_member(
    spec: MetricViewSpec, dim: DimensionArg
) -> tuple[_Member | None, str]:
    """The dimension's member column and how the fact reaches it, or the reason it cannot be ranked."""
    if dim.column is not None and not _PLAIN_COLUMN.fullmatch(dim.column):
        # The rank's SQL names the member column bare; anything else would be
        # written into the deployed view as SQL.
        return None, f"ranks {dim.column!r}, which is not a plain column name"
    if dim.column is not None and dim.table.lower() == spec.fact_table_key.lower():
        known = {c.lower() for c in spec.fact_columns}
        if spec.fact_columns and dim.column.lower() not in known:
            return None, f"ranks {dim.column}, which is not a column of the fact"
        return (
            _Member(
                dim.column, None, to_snake_case(dim.column), f"source.{dim.column}"
            ),
            "",
        )
    join = _view_join(spec, dim.table)
    if join is None:
        return (
            None,
            f"ranks the members of {dim.table}, which this view does not join: a rank needs the join",
        )
    on = _ON.match(str(join.get("join_on") or join.get("on") or ""))
    if on is None or on.group(2).lower() != str(join.get("name") or "").lower():
        return (
            None,
            f"the join of {dim.table} is not one equality on a column of the fact",
        )
    column = dim.column or on.group(
        3
    )  # a whole table ranks its rows, by the key the join matches
    rank_join = RankJoin(uc_yaml_name(str(join["source"])), on.group(1), on.group(3))
    name = str(join["name"])
    return _Member(column, rank_join, to_snake_case(column), f"{name}.{column}"), ""


def _aggregate(spec: MetricViewSpec, original: str) -> tuple[str | None, str]:
    """The ranked measure's aggregate, its ``source.`` references read from the rank's subquery."""
    measure = _find(spec.measures, original)
    if measure is None:
        if _find(spec.untranslatable, original) is not None:
            return None, f"ranks [{original}], which is not translated"
        return None, f"ranks [{original}], which is not a measure of this view"
    sql = str(measure.sql_expr or "")
    if measure.window_spec:
        return (
            None,
            f"ranks [{original}], a window measure: a rank over it has no static form",
        )
    if not has_aggregate(sql) or "MEASURE(" in sql.upper():
        return None, f"ranks [{original}], which is not a plain aggregate of the fact"
    if foreign_aliases(sql):
        return None, f"ranks [{original}], which reads a column of a dimension table"
    if spec.fact_columns:
        known = {c.lower() for c in spec.fact_columns}
        unknown = sorted(
            c for c in re.findall(r"\bsource\.(\w+)", sql) if c.lower() not in known
        )
        if unknown:
            return (
                None,
                f"ranks [{original}], which reads {unknown[0]}, not a column of the fact",
            )
    return rename_source(sql, AGG_ALIAS), ""


def fact_query(spec: MetricViewSpec) -> str:
    """The fact as a query: its own SQL or its table, with the view's filter applied."""
    body = spec.source_sql or select_all_from(uc_yaml_name(spec.source_table))
    if spec.source_filter:
        parts = spec.source_table.split(".")
        cat, sch = (parts[0], parts[1]) if len(parts) >= 2 else ("", "")
        condition = spark_sql_compat(spec.source_filter, cat, sch)
        body = (
            SQL("SELECT * FROM (\n{body}\n) {alias} WHERE {condition}")
            .format(
                body=SQL(body),
                alias=Identifier(_FACT_FILTER_ALIAS),
                condition=SQL(condition),
            )
            .render("databricks")
        )
    return body


class _ViewRanks:
    """The ranks of one view: builds its attributes, then the measures that read them."""

    def __init__(self, spec: MetricViewSpec) -> None:
        self.spec = spec
        self.attributes: dict[tuple[str, str, str, bool, bool], _Attribute] = {}
        self.by_rank: dict[str, _Attribute] = {}
        self.changed = False

    def run(self) -> bool:
        for measure in list(self.spec.untranslatable):
            if "RANKX" in str(measure.dax_expression or "").upper():
                self._rank(measure)
        for measure in list(self.spec.untranslatable):
            self._reader(measure)
        if self.attributes:
            self._compose()
        return self.changed

    def _refuse(self, measure: TranslationResult, reason: str) -> None:
        measure.skip_reason = reason
        self.changed = True

    def _rank(self, measure: TranslationResult) -> None:
        shape, reason = parse_rank(str(measure.dax_expression or ""))
        if shape is None:
            self._refuse(measure, reason)
            return
        member, reason = _resolve_member(self.spec, shape.dimension)
        if member is None:
            self._refuse(measure, reason)
            return
        sql, reason = _aggregate(self.spec, shape.measure)
        if sql is None:
            self._refuse(measure, reason)
            return
        ranked = _find(self.spec.measures, shape.measure)
        if ranked is None:  # _aggregate found it
            return
        table = to_snake_case(shape.dimension.table)
        key = (
            shape.dimension.table.lower(),
            member.column,
            shape.measure.lower(),
            shape.descending,
            shape.dense,
        )
        attribute = self.attributes.get(key)
        if attribute is None:
            attribute = self._new_attribute(key, table, ranked, sql, shape, member)
        self._become_rank(measure, attribute, shape)

    def _new_attribute(
        self,
        key: tuple[str, str, str, bool, bool],
        table: str,
        ranked: TranslationResult,
        sql: str,
        shape: RankShape,
        member: _Member,
    ) -> _Attribute:
        name = f"{table}_{ranked.measure_name}_rank"
        relation = RankRelation(
            attribute=name,
            member=member.column,
            aggregate=sql,
            descending=shape.descending,
            dense=shape.dense,
            join=member.join,
        )
        attribute = _Attribute(
            relation, table, shape.measure, member, shape.scope, shape.other_branches
        )
        self.attributes[key] = attribute
        if not any(d.get("name") == member.name for d in self.spec.dimensions):
            self.spec.dimensions.append(
                {
                    "name": member.name,
                    "expr": member.expr,
                    "comment": f"The {table} member a rank ranks",
                }
            )
        self.spec.dimensions.append(
            {
                "name": name,
                "expr": f"source.{name}",
                "comment": (
                    f"Rank of each {table} member by {shape.measure} over all data "
                    f"({'DESC' if shape.descending else 'ASC'}, "
                    f"{'Dense' if shape.dense else 'Skip'} ties). Static: see the measures that read it."
                ),
            }
        )
        return attribute

    def _become_rank(
        self, measure: TranslationResult, attribute: _Attribute, shape: RankShape
    ) -> None:
        grain = f"grain: the rank of a {attribute.dimension} member; group by {attribute.member.name}"
        text = f"{RANK_TEXT} · {grain}"
        if shape.scope is not None and shape.other_branches:
            text += (
                f" · Power BI ranks the {shape.scope} level's other branches at the other visual "
                "levels; this view ranks the members of the dimension only"
            )
        self._promote(
            measure, f"MIN(source.{attribute.relation.attribute})", text, attribute
        )
        self.by_rank[measure.original_name.lower()] = attribute

    def _promote(
        self, measure: TranslationResult, sql: str, text: str, attribute: _Attribute
    ) -> None:
        measure.sql_expr = sql
        measure.is_translatable = True
        measure.skip_reason = ""
        measure.category = CATEGORY
        measure.stated_difference = text
        self.spec.untranslatable.remove(measure)
        self.spec.measures.append(measure)
        attribute.readers.append(measure.original_name)
        self.changed = True

    def _reads_static_rank(self, dax: str) -> bool:
        refs = {ref.strip().lower() for ref in re.findall(r"\[([^\]]+)\]", dax)}
        return any(name in self.by_rank for name in refs)

    def _reader(self, measure: TranslationResult) -> None:
        dax = str(measure.dax_expression or "")
        if not self._reads_static_rank(dax):
            return  # reads no static rank: its gap and the reason it has stay as they are
        reader, reason = parse_reader(dax)
        if reader is None:
            if reason:
                self._refuse(measure, reason)
            return
        attribute = self.by_rank.get(reader.rank.lower())
        if attribute is None:
            return  # the rank it reads is not a static rank: the gap stays, named by its reason
        if (
            reader.dimension is not None
            and reader.dimension.table.lower() != attribute.dimension.lower()
        ):
            self._refuse(
                measure,
                f"filters {reader.dimension.table}, not the ranked {attribute.dimension}",
            )
            return
        sql, reason = self._filtered(reader, attribute)
        if sql is None:
            self._refuse(measure, reason)
            return
        text = f"{RANK_TEXT} · grain: group by {attribute.member.name}"
        if reader.all_members:
            text += (
                " · over ALL of the dimension, Power BI gives the total of the top members in every "
                "row of the query; this view gives each member's own value"
            )
        self._promote(measure, sql, text, attribute)

    def _filtered(
        self, reader: RankReader, attribute: _Attribute
    ) -> tuple[str | None, str]:
        ranked = _find(self.spec.measures, reader.measure)
        if ranked is None:
            return (
                None,
                f"reads [{reader.measure}], which is not translated in this view",
            )
        if ranked.window_spec:
            return (
                None,
                f"reads [{reader.measure}], a window measure: a rank filter has no form for it",
            )
        condition = (
            f"source.{attribute.relation.attribute} {reader.operator} {reader.number}"
        )
        sql = filter_aggregates(str(ranked.sql_expr or ""), condition)
        if sql is None:
            return (
                None,
                f"reads [{reader.measure}], which is not a plain aggregate: a rank filter has no form for it",
            )
        if reader.otherwise_zero:
            # A filtered aggregate over no rows is NULL; the DAX gives 0 there.
            sql = f"COALESCE({sql}, 0)"
        return sql, ""

    def _compose(self) -> None:
        relations = [attribute.relation for attribute in self.attributes.values()]
        self.spec.source_sql = compose_source(fact_query(self.spec), relations)
        self.spec.source_filter = ""
        self.spec.static_rank_source = True


def _report(key: str, attributes: list[_Attribute]) -> list[dict[str, object]]:
    return [
        {
            "view": key,
            "attribute": a.relation.attribute,
            "dimension": a.dimension,
            "measure": a.measure,
            "member": a.member.name,
            "order": "DESC" if a.relation.descending else "ASC",
            "ties": "Dense" if a.relation.dense else "Skip",
            "measures": list(a.readers),
        }
        for a in attributes
    ]


def add_static_ranks(
    specs: Mapping[str, MetricViewSpec],
    config: Mapping[str, object] | None,
    limitations: dict,
) -> list[str]:
    """Build the static ranks of every view, when the option is on. Returns the views that changed (their
    comments are rebuilt by the caller). Records each attribute under ``limitations["static_ranks"]``.
    """
    if not enabled(config):
        return []
    changed: list[str] = []
    report: list[dict[str, object]] = []
    for key, spec in specs.items():
        built = _ViewRanks(spec)
        if built.run():
            changed.append(key)
        report.extend(_report(key, list(built.attributes.values())))
    if report:
        limitations["static_ranks"] = report
    return changed
