"""The dimension table a join reads, by one name, for the multi-fact grouping (``multi_fact_views``).

A join of a fact names its dimension table by the source the join carries, and the same
dimension reaches the planning under two names. A join the join detector made carries the
table's PHYSICAL name (the table its Power Query reads: ``FROM`` in the native SQL), and a join
the config's enrichment carries the Power BI table's own name (``c_dim_geography``). Power BI
has one such dimension; the grouping compared the two names as two dimensions, so facts that
join the same geography table on the same column shared no conformed dimension (their measures
were refused) and a combined view carried the one table as two joins, each with its own
columns (the company code exposed for one part of the facts only).

This module maps a join to the Power BI table it stands for, so the grouping compares the table,
not the spelling:

* the source's last name is a Power BI table's name (case-insensitive): that table;
* else it is the physical name of one or more Power BI tables (their ``FROM``, in the M
  expression): the one of them whose name matches the join's alias (``dim_geography`` for
  ``C_Dim_Geography``, and ``Dim_Geography`` alike); a physical name read by several tables
  that the alias does not tell apart, or by none, stays as it is (no mapping: the join keeps
  its own name, as before).

A mapping only changes how two joins are compared; the view's own sources are not changed (they
are bound to the source layer as before). Pure: reads the pipeline's M expressions and specs.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import TYPE_CHECKING

from .physical_name_resolver import _norm_table, physical_table

if TYPE_CHECKING:
    from .pipeline import MetricViewPipeline

#: The (join alias, source lower-cased) -> the Power BI table it stands for (lower-cased).
Names = Mapping[tuple[str, str], str]

# A native query's ``FROM`` in any case (physical_table matches the upper-case form only).
_FROM = re.compile(r"""\bfrom\s+[`"]?([^\s"`,)]+)""", re.IGNORECASE)


def _leaf(name: str) -> str:
    return name.rsplit(".", 1)[-1].strip("`\"").lower()


def _physical(m_expr: str) -> str | None:
    """The physical table an M expression reads, lower-cased, or None."""
    name = physical_table(m_expr)
    if name is None and re.search(r"\bNativeQuery\b", m_expr or "", re.IGNORECASE):
        hits = _FROM.findall(m_expr)
        name = hits[-1] if hits else None
    return _leaf(name).lower() if name else None


def _tables(pipeline: MetricViewPipeline) -> tuple[dict[str, str], dict[str, list[str]]]:
    """Power BI table name (lower) -> the name; physical name (lower) -> the Power BI tables
    that read it."""
    expressions = getattr(pipeline, "_mquery_expressions", None) or {}
    by_name = {str(t).lower(): str(t) for t in expressions}
    by_physical: dict[str, list[str]] = {}
    for table, m_expr in expressions.items():
        physical = _physical(str(m_expr or ""))
        if physical:
            by_physical.setdefault(physical, []).append(str(table))
    return by_name, by_physical


def dimension_names(pipeline: MetricViewPipeline) -> dict[tuple[str, str], str]:
    """The mapping (module doc) for every join of every spec of the pipeline; a join with no
    mapping is not in it."""
    by_name, by_physical = _tables(pipeline)
    out: dict[tuple[str, str], str] = {}
    for spec in getattr(pipeline, "all_specs", {}).values():
        for join in spec.joins or []:
            alias = str(join.get("name") or "")
            source = str(join.get("source") or "")
            leaf = _leaf(source)
            if not alias or not leaf:
                continue
            table = by_name.get(leaf)
            if table is None:
                candidates = by_physical.get(leaf, [])
                matching = [
                    t for t in candidates if _norm_table(t) == _norm_table(alias)
                ]
                table = matching[0] if len(matching) == 1 else None
            if table is not None:
                out[(alias, source.lower())] = table.lower()
    return out
