"""A source query a pass builds around the fact, kept for read mode as well (``read_from_source_layer``).

Some passes give a view a source query that wraps the fact: the calendar rows (``calendar_rows``)
and the totals of an unrelated table (``disconnected_totals``). Outside read mode the query reads
the fact's own SQL or table, the calendar's table and the unrelated table's query, as before.

In read mode the view reads the fact's source-layer view, and the binding clears the view's SQL
(the source view folds the Power Query in). Without more, the wrapping query would be lost. So each
pass builds its query twice, with one function (``wrap_fact_source``):

* the query as it was (``spec.source_sql``), byte for byte;
* a template (``spec.source_template``) in which the fact, a join's table and another table are
  placeholders. The binding fills them in (``render``): the fact is ``SELECT * FROM <its source
  view>``, a join's table is the join's source as bound (the dimension's source view), another table
  is ``SELECT * FROM <its source view>``, or its query outside read mode when it has no view.

The metric view, not the source layer, carries the query: the source views stay the translation of
each Power Query, the same for every metric view, join and consumer that reads them, and the deploy
and heal loop sees the same kind of view it sees outside read mode (a metric view over a query).

Pure functions: no I/O.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping
from typing import Protocol

from src.utils.sql_compose import SQL

from .data_classes import MetricViewSpec

FACT = "{{kasal:fact}}"
_PART = "{{kasal:part:%d}}"
_TOKEN = re.compile(r"\{\{kasal:part:(\d+)\}\}")
_JOIN_PART = "join:"
_PLAIN_NAME = re.compile(r"^[\w.`-]+$")


class Names(Protocol):
    """How a pass names the tables its query reads besides the fact."""

    def join(self, alias: str, raw: str) -> str:
        """The table of the join ``alias``; ``raw`` is its source outside read mode."""
        ...

    def table(self, key: str, raw_query: str) -> str:
        """The rows of the Power BI table ``key`` as a query; ``raw_query`` outside read mode."""
        ...


class _Raw:
    """The names outside read mode: what the pass read before."""

    def join(self, alias: str, raw: str) -> str:
        return raw

    def table(self, key: str, raw_query: str) -> str:
        return raw_query


class _Placeholders:
    """The names of the template: placeholders the binding fills in."""

    def __init__(self, spec: MetricViewSpec) -> None:
        self.spec = spec

    def _part(self, key: str, raw: str) -> str:
        self.spec.source_template_tables.append((key, raw))
        return _PART % (len(self.spec.source_template_tables) - 1)

    def join(self, alias: str, raw: str) -> str:
        return self._part(_JOIN_PART + alias, raw)

    def table(self, key: str, raw_query: str) -> str:
        return self._part(key, raw_query)


def wrap_fact_source(
    spec: MetricViewSpec,
    build: Callable[[str, Names], str],
    fact_query: Callable[[MetricViewSpec], str],
) -> None:
    """Give the view the source ``build(<the fact as a query>, names)``, and its read-mode template.

    ``fact_query(spec)`` is the fact as a query outside read mode (its SQL or table, its filter
    applied). The template wraps the previous template, or the fact placeholder."""
    inner = spec.source_template or FACT
    spec.source_sql = build(fact_query(spec), _Raw())
    spec.source_template = build(inner, _Placeholders(spec))
    spec.source_filter = ""


def select_all_from(source: str) -> str:
    """``SELECT * FROM <source>``: ``source`` is a table or view name Kasal bound (already
    quoted where it has to be, as ``uc_yaml_name`` / the source layer wrote it)."""
    return SQL("SELECT * FROM {source}").format(source=SQL(source)).render("databricks")


def _as_table(source: str) -> str:
    """A join's source where a table goes: a name as it is, a query in parentheses."""
    return source if _PLAIN_NAME.match(source.strip()) else f"({source})"


def render(
    spec: MetricViewSpec,
    fact_view: str,
    join_sources: Mapping[str, str],
    views: Mapping[str, str],
) -> str:
    """The template with the source-layer views filled in (see module). ``join_sources``: each
    join's source as bound; ``views``: the source view of each table that has one."""
    tables = spec.source_template_tables

    def fill(match: re.Match) -> str:
        key, raw = tables[int(match.group(1))]
        if key.startswith(_JOIN_PART):
            return _as_table(join_sources.get(key[len(_JOIN_PART) :], raw))
        view = views.get(key)
        return select_all_from(view) if view else raw

    text = spec.source_template.replace(FACT, select_all_from(fact_view))
    return _TOKEN.sub(fill, text)
