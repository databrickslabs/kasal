"""A join renamed when a dimension of the view has its name.

In a metric view, a name in an expression resolves to the view's DIMENSION of that name
before it resolves to a join (``measure_column_binding``). A dimension named like a join
therefore hides the join from every other expression: with the join ``product`` and the
dimension ``product: product.Product``, the dimension ``category: product.Category`` reads
the field ``Category`` of the STRING dimension ``product``, and the deploy fails with
``INVALID_EXTRACT_BASE_FIELD_TYPE`` (Can't extract a value from "product.product"). The
collision is common: a Power BI dimension table ``Product`` with a column ``Product``, whose
column becomes the dimension ``product`` (``dimension_tables.expose_table_columns``, the
member of a static rank) while the join is named after the table.

The dimension keeps its name (it is the name a visual and a reconciliation check group by);
the join is renamed (``product`` -> ``product_table``) and every reference to it is rewritten
(dimensions, measures, the ON clauses of the joins). A view without such a collision is left
unchanged.

Pure functions: no I/O.
"""

from __future__ import annotations

import re
from collections.abc import Iterator, Mapping

from .data_classes import MetricViewSpec

#: What the renamed join is called: ``<join>`` + this suffix (then a number, when taken).
SUFFIX = "_table"
#: The alias a metric view gives its fact: never a join's new name.
_FACT_ALIAS = "source"
#: String literals: a reference inside one is text, not a column read.
_LITERAL = re.compile(r"'(?:[^'\\]|''|\\.)*'")


def _joins(joins: object) -> Iterator[dict]:
    """Every join of the view, nested joins included."""
    for join in joins if isinstance(joins, list) else []:
        if isinstance(join, dict):
            yield join
            yield from _joins(join.get("joins"))


def rename_alias(text: str, old: str, new: str) -> str:
    """``old.<col>`` (the alias back-quoted or not, any case) rewritten to ``new.<col>``
    outside string literals. ``x.old.col`` and ``old_x.col`` are other names: unchanged.
    """
    if not text or not old:
        return text
    pattern = re.compile(rf"(?<![\w.`])(`?){re.escape(old)}\1\.", re.IGNORECASE)
    out, at = [], 0
    for literal in _LITERAL.finditer(text):
        out.append(pattern.sub(f"{new}.", text[at : literal.start()]))
        out.append(literal.group(0))
        at = literal.end()
    out.append(pattern.sub(f"{new}.", text[at:]))
    return "".join(out)


def _free_alias(alias: str, taken: set[str]) -> str:
    candidate, n = f"{alias}{SUFFIX}", 2
    while candidate.lower() in taken:
        candidate, n = f"{alias}{SUFFIX}{n}", n + 1
    return candidate


def unshadow_join_aliases(
    spec: MetricViewSpec, fact_join_map: Mapping[str, Mapping] | None = None
) -> dict[str, Mapping]:
    """Rename each join of ``spec`` that a dimension's name hides, in place, with every
    reference to it. Returns ``fact_join_map`` with the renamed aliases (a copy)."""
    renamed_map = dict(fact_join_map or {})
    dimensions = {str(d.get("name") or "").lower() for d in spec.dimensions}
    joins = list(_joins(spec.joins))
    colliding = [j for j in joins if str(j.get("name") or "").lower() in dimensions]
    if not colliding:
        return renamed_map
    taken = dimensions | {str(j.get("name") or "").lower() for j in joins}
    taken |= {m.measure_name.lower() for m in spec.measures if m.measure_name}
    taken.add(_FACT_ALIAS)
    for join in colliding:
        old = str(join["name"])
        new = _free_alias(old, taken)
        taken.add(new.lower())
        join["name"] = new
        _rewrite(spec, joins, old, new)
        for table, cfg in renamed_map.items():
            if str(cfg.get("alias") or "").lower() == old.lower():
                renamed_map[table] = {**cfg, "alias": new}
    return renamed_map


def _rewrite(spec: MetricViewSpec, joins: list[dict], old: str, new: str) -> None:
    """Every reference to the join ``old`` in ``spec`` reads ``new``."""
    for dimension in spec.dimensions:
        dimension["expr"] = rename_alias(str(dimension.get("expr") or ""), old, new)
    for measure in spec.measures:
        if measure.sql_expr:
            measure.sql_expr = rename_alias(measure.sql_expr, old, new)
    for join in joins:
        for key in ("join_on", "on"):
            if join.get(key):
                join[key] = rename_alias(str(join[key]), old, new)
