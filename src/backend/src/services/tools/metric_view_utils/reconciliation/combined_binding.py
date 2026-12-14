"""The Power BI table a combined view is compared on.

A combined view reads several facts, and the reconciliation maps it to one of them: its first
fact, in the order the view lists them. Two features write combined views, and each records its
facts in its own limitation: ``cross_table_union_sources`` (``combined_views``, keyed by the view)
and ``multi_fact_views`` (``multi_fact_views.views``, keyed by the view with its ``facts``). Both
are read here, so a combined view gets the same binding whichever feature made it.
"""

from __future__ import annotations

from ..raw_fields import as_map


def pbi_fact_by_view(limitations: object) -> dict[str, str]:
    """``{combined view: its first fact}`` from a generator run's limitations."""
    limits = as_map(limitations)
    facts_by_view: dict[str, object] = dict(as_map(limits.get("combined_views")))
    multi = as_map(as_map(limits.get("multi_fact_views")).get("views"))
    for view, row in multi.items():
        facts_by_view.setdefault(str(view), as_map(row).get("facts"))
    out: dict[str, str] = {}
    for view, facts in facts_by_view.items():
        if isinstance(facts, list) and facts:
            out[str(view)] = str(facts[0])
    return out
