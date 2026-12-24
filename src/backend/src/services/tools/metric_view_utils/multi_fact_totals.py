"""Disconnected tables on a multi-fact view: their aggregates are constant columns of the union.

A table with no relationship at all (a disconnected daily calendar, a target table) filters no
fact. In DAX an aggregate over it is that table's grand total (within its own Power Query),
whatever the query groups or filters by. For the multi-fact grouping such a table is neither a
fact nor a dimension (``multi_fact_dimensions.disconnected_tables``): a measure that reads two
facts and it reads the two facts.

On the combined view each aggregate over it is written as ``disconnected_totals`` writes it on a
single-fact view: ``MAX(source._kasal_total_<table>_<column>_<aggregate>)``, a column the source
holds as a scalar subquery over the table's rows. The union is wrapped once::

    SELECT _kt_src.*, (SELECT COUNT(*) ... FROM (<the table's rows>) _kt_t) AS _kasal_total_...
    FROM (<the UNION ALL of the facts>) _kt_src

so every row of every arm carries the same value, and the aggregate is not restricted to one
fact's rows (no ``kasal_fact`` filter: ``MAX`` over any group of rows is the total). That is
Power BI's value wherever the view has a row, with no stated difference.

An aggregate CALCULATE filters on the table's own columns only
(``CALCULATE(MAX(T[x]), T[flag] = "y")``) is a constant as well: its total has that ``WHERE``
(``disconnected_filters``). Rewritten only where it is exact: an aggregate is replaced only when
the measure, without those aggregates, names the table no more, and a filter that reads another
table, a measure or a function is refused with the reason (``rewrite``'s third value). Pure.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping

from .data_classes import TableInfo
from .disconnected_totals import (
    Total,
    _calls,
    _key,
    _Model,
    _total_for,
    _total_query,
    _without,
    compose_source,
    total_refusal,
)
from .source_template import Names, select_all_from


def rewrite(
    dax: str,
    disconnected: Iterable[str],
    model: _Model,
    view: str,
) -> tuple[str, list[Total], str]:
    """``dax`` with each aggregate over a disconnected table read as the view's total column
    (``MAX(<view>[<column>])``), the totals, and why a total filtered on its own table was
    not written ("" when none was refused). Unchanged when nothing can be rewritten.
    """
    wanted = {_key(t) for t in disconnected}
    out, totals, refused = dax, [], ""
    for table in sorted({c.table for c in _calls(dax)} & wanted):
        own = [c for c in _calls(out) if c.table == table]
        if table in model.tables_of(_without(out, own)):
            continue  # the measure reads the table otherwise too
        found = [_total_for(c, model) for c in own]
        if any(t is None for t in found):
            refused = refused or next(
                (r for r in (total_refusal(c, model) for c in own) if r), ""
            )
            continue
        paired = [(c, t) for c, t in zip(own, found) if t is not None]
        for call, total in sorted(
            paired, key=lambda pair: pair[0].start(), reverse=True
        ):
            out = out[: call.start()] + f"MAX({view}[{total.name}])" + out[call.end() :]
            totals.append(total)
    return out, totals, refused


def as_dicts(totals: Iterable[Total]) -> dict[str, dict[str, str]]:
    """Column name -> the total, in the shape ``disconnected_totals`` records."""
    return {t.name: t.as_dict() for t in totals}


def wrap(
    union: str,
    totals: Mapping[str, Mapping[str, str]],
    mquery_tables: Mapping[str, TableInfo],
    names: Names,
) -> str:
    """The union with each total as one more column, computed once."""
    if not totals:
        return union
    queries: dict[str, Callable[[Names], str]] = {}
    for name, total in totals.items():
        query = _total_query(total, mquery_tables)
        if query is not None:
            queries[name] = query
    if not queries:
        return union
    return compose_source(union, {n: q(names) for n, q in queries.items()})


class EmittedNames:
    """How the totals read a table once the views are bound: the table's own emitted view
    source when it is a name (its source view in read mode), else its query."""

    def __init__(self, sources: Mapping[str, str]) -> None:
        self.sources = sources

    def join(self, alias: str, raw: str) -> str:
        return raw

    def table(self, key: str, raw_query: str) -> str:
        source = self.sources.get(key)
        return select_all_from(source) if source else raw_query


class RawNames:
    """The tables as the generator read them (outside read mode)."""

    def join(self, alias: str, raw: str) -> str:
        return raw

    def table(self, key: str, raw_query: str) -> str:
        return raw_query
