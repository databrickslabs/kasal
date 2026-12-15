"""Which table a measure's column reference reads: the fact's column or the joined dimension's.

In a metric view, a bare column name in a measure expression resolves to the view's DIMENSION
of that name when there is one, and to the source's column only when there is none (checked on
a SQL warehouse: with ``region: regions.region`` a dimension, ``FILTER (WHERE region IN (...))``
reads ``regions.region`` and drops the fact rows whose code the dimension table lacks). The YAML
writer strips ``source.`` inside ``FILTER (WHERE ...)`` (``yaml_emitter._clean_filter_prefixes``)
and several translators write bare names, which was right while every dimension of a fact column
read that column. Since a view reads a join's key through the join and exposes the columns of
its dimension tables (``dimension_tables.py``), a dimension of the same name can read the
dimension table instead, and the bare name changed meaning with no error.

``bind_measure_columns`` runs on the measures as the writer emits them, with the view's final
dimensions, and makes every reference that a dimension shadows explicit:

* **A fact column.** A bare name whose dimension does not read ``source.<name>``, which the
  fact has (or whose columns are not known), and which the measure's DAX does not name on a
  dimension table only, becomes ``source.<name>``: DAX ``Sales[region]`` filters the fact's
  own column.
* **A dimension table's column.** A reference whose DAX names the column only on dimension
  tables that the view joins under one alias (``Regions[region]``) reads that alias
  (``regions.region``), whether it was written bare or as ``source.<name>``: Power BI filters
  the dimension's column, so a fact row with no dimension row is not in the filter, and a column
  only the dimension table has is not read from the fact.

Unshadowed bare names are left as they are: they resolve to the source's column already.
Pure functions: no I/O.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping

from .data_classes import MetricViewSpec, TranslationResult
from .utils import to_snake_case

#: String literals, ``MEASURE(name)`` calls and ``AS <type or alias>``: never a column read.
_MASKED = re.compile(
    r"'(?:[^'\\]|''|\\.)*'|\bMEASURE\s*\(\s*`?\w+`?\s*\)|\bAS\s+\w+",
    re.IGNORECASE,
)
_BARE = re.compile(r"(?<![\w.`])(`?)([A-Za-z_]\w*)\1(?![\w`])(?!\s*[.(])")
_SOURCE_REF = re.compile(r"(?<![\w.`])source\.(`?)(\w+)\1(?![\w`])", re.IGNORECASE)
_DAX_COLUMN = re.compile(r"(?:'((?:[^']|'')+)'|([A-Za-z_][\w.]*))?\s*\[([^\]]+)\]")
_QUALIFIED = re.compile(r"(?<![\w.`])source\.`?(\w+)`?", re.IGNORECASE)
#: Words a measure's SQL uses that are no column, whatever a dimension is called.
_KEYWORDS = frozenset(
    "and or not in is null case when then else end true false between like ilike rlike "
    "filter where distinct all any some exists interval year quarter month week day hour "
    "minute second date timestamp over partition by order asc desc nulls first last rows "
    "range unbounded preceding following current row cast try_cast string int bigint "
    "double float decimal boolean".split()
)


def _loose(name: str) -> str:
    return re.sub(r"[^a-z0-9]", "", str(name).lower())


def dax_column_tables(dax: str) -> dict[str, set[str]]:
    """``{column (loose): {table (lower case)}}`` of every ``Table[Column]`` the DAX names;
    ``""`` for a ``[name]`` without a table (a measure, or a column of the row context).
    """
    out: dict[str, set[str]] = {}
    for m in _DAX_COLUMN.finditer(dax or ""):
        table = (m.group(1) or "").replace("''", "'") or (m.group(2) or "")
        out.setdefault(_loose(m.group(3)), set()).add(table.lower())
    return out


def join_aliases_by_table(spec: MetricViewSpec) -> dict[str, str]:
    """``{Power BI table (lower case): join alias}`` of the view's joins to other tables."""
    out: dict[str, str] = {}
    for join in spec.joins:
        alias = str(join.get("name") or "")
        if not alias:
            continue
        table = str(join.get("_pbi_table") or "")
        for key in {table.lower(), alias.lower()} - {""}:
            out.setdefault(key, alias)
    return out


def _fact_columns(spec: MetricViewSpec) -> set[str]:
    """The fact columns the view is known to read (lower case): its known columns, and what
    its dimensions and joins read as ``source.<col>``. Empty when nothing is known."""
    cols = {c.lower() for c in [*spec.fact_columns, *spec.derived_source_columns]}
    texts = [str(d.get("expr") or "") for d in spec.dimensions]
    texts += [str(j.get("join_on") or j.get("on") or "") for j in spec.joins]
    for text in texts:
        cols.update(c.lower() for c in _QUALIFIED.findall(text))
    return cols


def _matches(table: str, fact: str) -> bool:
    return table in (fact, to_snake_case(fact))


class _Binder:
    """The rewrite of one view's measures (state shared by the two rules)."""

    def __init__(self, spec: MetricViewSpec) -> None:
        self.fact = (spec.fact_table_key or "").lower()
        self.aliases = join_aliases_by_table(spec)
        self.joined = {str(j.get("name") or "").lower() for j in spec.joins}
        self.columns = _fact_columns(spec)
        self.columns_known = bool(spec.fact_columns)
        # A column a source query adds (a folded calendar) is the source's by construction.
        self.added = {c.lower() for c in spec.derived_source_columns}
        parameters = {str(p.get("name") or "").lower() for p in spec.parameters}
        self.shadowing = {
            str(d.get("name") or "").lower(): str(d.get("expr") or "")
            for d in spec.dimensions
            if str(d.get("name") or "").lower() not in parameters
        }

    def dimension_alias(self, column: str, mentions: Mapping[str, set[str]]) -> str:
        """The join alias the DAX reads ``column`` from, when it names the column on joined
        dimension tables only, all under one alias; "" otherwise."""
        tables = mentions.get(_loose(column))
        if (
            column.lower() in self.added
            or not tables
            or "" in tables
            or any(_matches(t, self.fact) for t in tables)
        ):
            return ""
        aliases = {
            self.aliases.get(t) or self.aliases.get(to_snake_case(t)) for t in tables
        }
        if len(aliases) != 1 or None in aliases:
            return ""
        alias = str(next(iter(aliases)))
        return alias if alias.lower() in self.joined else ""

    def shadowed(self, name: str) -> bool:
        """A dimension has the name and does not read the fact's column of that name."""
        expr = self.shadowing.get(name.lower())
        if expr is None or name.lower() in _KEYWORDS:
            return False
        plain = re.sub(r"[`\s]", "", expr).lower()
        return plain != f"source.{name.lower()}"

    def bind(self, sql: str, dax: str) -> str:
        mentions = dax_column_tables(dax)

        def source_ref(m: re.Match[str]) -> str:
            alias = self.dimension_alias(m.group(2), mentions)
            return f"{alias}.{m.group(2)}" if alias else m.group(0)

        def bare_ref(m: re.Match[str]) -> str:
            name = m.group(2)
            if not self.shadowed(name):
                return m.group(0)
            alias = self.dimension_alias(name, mentions)
            if alias:
                return f"{alias}.{name}"
            if name.lower() in self.columns or not self.columns_known:
                return f"source.{name}"
            return m.group(0)

        def segment(text: str) -> str:
            return _BARE.sub(bare_ref, _SOURCE_REF.sub(source_ref, text))

        out: list[str] = []
        pos = 0
        for masked in _MASKED.finditer(sql):
            out.append(segment(sql[pos : masked.start()]))
            out.append(masked.group(0))
            pos = masked.end()
        out.append(segment(sql[pos:]))
        return "".join(out)


def bind_measure_columns(
    spec: MetricViewSpec, measures: Iterable[TranslationResult]
) -> list[str]:
    """Rewrite each measure's column references by the two rules of the module docstring.
    Returns the names of the measures whose SQL changed."""
    binder = _Binder(spec)
    changed: list[str] = []
    for measure in measures:
        if not measure.sql_expr:
            continue
        bound = binder.bind(measure.sql_expr, str(measure.dax_expression or ""))
        if bound != measure.sql_expr:
            measure.sql_expr = bound
            changed.append(measure.measure_name)
    return changed


def rewrite_cross_table_refs(
    spec: MetricViewSpec,
    measures: Iterable[TranslationResult],
    fact_join_map: Mapping[str, Mapping],
) -> None:
    """``source.col`` -> ``alias.col`` when the column belongs to a joined FACT table of the
    view (``fact_join_map``'s ``column_map``), not the source table."""
    by_column: dict[str, str] = {}
    for join in spec.joins:
        for cfg in fact_join_map.values():
            if cfg.get("alias") == join["name"]:
                for col in (cfg.get("column_map") or {}).values():
                    by_column[col] = join["name"]
    if not by_column:
        return
    for measure in measures:
        if not measure.sql_expr:
            continue
        for col, alias in by_column.items():
            measure.sql_expr = re.sub(
                rf"\bsource\.{re.escape(col)}\b", f"{alias}.{col}", measure.sql_expr
            )
