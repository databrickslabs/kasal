"""The tables a DAX measure reads, judged against the tables of the model.

A ``Table[column]`` whose table the model does not have cannot be a column of the view: a
measure that adds one (``Revenue + Revenue * Adjustment[Value]``) would otherwise be emitted
as the part of it that the rules can read. Judged only when the model's tables are known.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping

#: A qualified column reference ``Table[col]`` or ``'Table name'[col]``: the table name.
_TABLE_QUALIFIER = re.compile(r"(?:'([^']+)'|\b([A-Za-z_]\w*))\[")


def unknown_table_reference(
    dax: str,
    table_key: str,
    model_tables: Iterable[str],
    dim_aliases: Mapping[str, object],
    fact_joins: Mapping[str, object],
) -> str | None:
    """The first table of ``dax`` that is not a model table, the view, or a join the view is
    built on (``dim_aliases`` and ``fact_joins`` are keyed by table name). None when every one
    is, and always None when ``model_tables`` is empty (nothing is known to judge by)."""
    tables = {t.lower() for t in model_tables}
    if not tables:
        return None
    known = tables | {table_key.lower()}
    known |= {k.lower() for k in dim_aliases}
    known |= {k.lower() for k in fact_joins}
    for match in _TABLE_QUALIFIER.finditer(dax):
        table = match.group(1) or match.group(2)
        if table.lower() not in known:
            return table
    return None
