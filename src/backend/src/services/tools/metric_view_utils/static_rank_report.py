"""The migration report's section "Ranks computed in the source" (``static_ranks.py``): each rank attribute,
the dimension and measure it ranks, its order and tie rule, and the measures that read it. Pure functions
over the limitations record: no I/O."""

from __future__ import annotations

from collections.abc import Mapping

from .static_rank_shapes import OPTION


def static_rank_lines(limitations: Mapping[str, object]) -> list[str]:
    """The markdown lines of the section; none when the option built no rank."""
    rows = limitations.get("static_ranks")
    if not isinstance(rows, list) or not rows:
        return []
    lines = ["", "## Ranks computed in the source", ""]
    lines.append(
        f"Set by the `{OPTION}` option. A rank is computed in the view's source over all data "
        "(every member of the dimension, the measure with no filter of the query): it does not "
        "react to the filters of a query. It equals the Power BI rank only when no other filter is "
        "active. Group by the member dimension named in the table to read the rank of each member; "
        "a rank read at a coarser grain is the best rank inside the group."
    )
    lines.append("")
    lines.append(
        "| View | Rank attribute | Dimension | Ranked measure | Order | Ties | Member dimension | Measures that read it |"
    )
    lines.append("|---|---|---|---|---|---|---|---|")
    lines.extend(_row(row) for row in rows if isinstance(row, Mapping))
    return lines


def _row(row: Mapping[str, object]) -> str:
    readers = row.get("measures")
    names = (
        ", ".join(str(n) for n in readers)
        if isinstance(readers, list) and readers
        else "none"
    )
    return (
        f"| {row.get('view')} | `{row.get('attribute')}` | {row.get('dimension')} | "
        f"{row.get('measure')} | {row.get('order')} | {row.get('ties')} | "
        f"`{row.get('member')}` | {names} |"
    )
