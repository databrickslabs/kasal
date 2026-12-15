"""A batched LLM answer may only filter on what its own DAX justifies.

Several measures go to the model in one call (``dax_llm_batch_round``). Once, a measure's answer
came back with the filters of its neighbour: ``CALCULATE(SUMX(f, f[q]))`` answered as
``SUM(q) FILTER (WHERE wkctr.type IN (...) AND country NOT IN (...))``, literals that occur only in
the DAX of another measure of the same batch. The view held a wrong number, with no warning.

:func:`borrowed_filter_violation` refuses such an answer. What justifies a literal or a column: the
measure's own DAX, the DAX of the measures it reads (followed through the view's DAX, a few levels
deep) and the SQL the rules wrote for those. A string literal of the SQL, or a column it reads,
that is in none of those and IS in the DAX of another measure of the batch was borrowed. Anything
else (a literal from the domain context, a column named differently from the DAX) is not judged
here; the identifier and shape checks still apply. The caller retries the measure alone.

Pure functions over the texts: no I/O.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping

_DAX_STRING = re.compile(r'"((?:[^"]|"")*)"')
_SQL_STRING = re.compile(r"'((?:[^']|'')*)'")
_DAX_COLUMN = re.compile(r"(?:'[^']+'|\b[A-Za-z_][\w]*)?\[([^\]]+)\]")
_SQL_COLUMN = re.compile(
    r"(?<![\w`])(?:`[^`]+`|[A-Za-z_]\w*)\s*\.\s*(`[^`]+`|[A-Za-z_]\w*)"
)
_BARE_REF = re.compile(r"(?<![\w'\]\)])\[([^\]]+)\]")
_DEPTH = 4


def _letters(name: str) -> str:
    return re.sub(r"[^0-9a-z]", "", name.strip().strip("`").lower())


def _dax_literals(dax: str) -> set[str]:
    return {
        m.replace('""', '"').strip().lower() for m in _DAX_STRING.findall(dax or "")
    }


def _sql_literals(sql: str) -> set[str]:
    return {
        m.replace("''", "'").strip().lower() for m in _SQL_STRING.findall(sql or "")
    }


def _dax_columns(dax: str) -> set[str]:
    return {_letters(c) for c in _DAX_COLUMN.findall(dax or "")}


def justifying_texts(
    dax: str,
    measure_dax: Mapping[str, str] | None,
    measure_sql: Mapping[str, str] | None = None,
) -> tuple[list[str], list[str]]:
    """(DAX texts, SQL texts) that justify an answer for ``dax``: the DAX itself and the DAX of
    every measure it reads (a few levels deep), with the rules' SQL of those measures.
    """
    by_lower = {k.strip().lower(): v for k, v in (measure_dax or {}).items()}
    sql_lower = {k.strip().lower(): v for k, v in (measure_sql or {}).items()}
    daxes, sqls = [dax or ""], []
    seen: set[str] = set()
    frontier = [dax or ""]
    for _ in range(_DEPTH):
        nxt: list[str] = []
        for text in frontier:
            for ref in _BARE_REF.findall(text):
                key = ref.strip().lower()
                if key in seen:
                    continue
                seen.add(key)
                if key in by_lower:
                    daxes.append(by_lower[key])
                    nxt.append(by_lower[key])
                if key in sql_lower:
                    sqls.append(sql_lower[key])
        frontier = nxt
    return daxes, sqls


def borrowed_filter_violation(
    dax: str,
    sql: str,
    neighbours: Iterable[str],
    measure_dax: Mapping[str, str] | None = None,
    measure_sql: Mapping[str, str] | None = None,
) -> str | None:
    """The reason when the answer ``sql`` for ``dax`` reads a literal or a column found only in
    the DAX of another measure of its batch (``neighbours``); None otherwise."""
    daxes, sqls = justifying_texts(dax, measure_dax, measure_sql)
    own_literals = set().union(
        *(_dax_literals(t) for t in daxes), *(_sql_literals(t) for t in sqls)
    )
    own_columns = set().union(*(_dax_columns(t) for t in daxes))
    own_columns |= {_letters(c) for t in sqls for c in _SQL_COLUMN.findall(t)}
    other_dax = [d for d in neighbours if d and d != dax]
    other_literals = (
        set().union(*(_dax_literals(d) for d in other_dax)) if other_dax else set()
    )
    other_columns = (
        set().union(*(_dax_columns(d) for d in other_dax)) if other_dax else set()
    )
    for literal in sorted(_sql_literals(sql)):
        if literal and literal in other_literals and literal not in own_literals:
            return (
                f"the SQL filters on '{literal}', which only another measure of the same batch "
                "reads: a filter borrowed from a neighbour"
            )
    for column in _SQL_COLUMN.findall(sql or ""):
        key = _letters(column)
        if key and key in other_columns and key not in own_columns:
            return (
                f"the SQL reads {column.strip('`')}, which only another measure of the same batch "
                "reads: a column borrowed from a neighbour"
            )
    return None
