"""Every measure of a metric view executes: one ``SELECT COUNT(*)`` per measure.

Only counts and timings are reported, never values. With ``group_by`` each measure runs
grouped by that dimension (window measures often fail only when grouped), and the group
count is reported. With ``timing`` the per-measure wall time is reported and measures slower
than the threshold are flagged ``slow``.
"""

from __future__ import annotations

import time
from collections.abc import Mapping

from src.utils.sql_compose import SQL, Identifier

from .sql_helpers import SqlRunner, error_text, first_cell
from .transient import NOT_CHECKED, TransientFailure


def window_orders(spec: Mapping[str, object]) -> dict[str, str]:
    """``{measure: dimension}`` for the prior-year measures of a YAML spec: the dimension
    each window orders by. Such a measure returns a value only when grouped by that
    dimension, so the check groups it by it (not by the caller's ``group_by``)."""
    orders: dict[str, str] = {}
    raw = spec.get("measures")
    for item in raw if isinstance(raw, list) else []:
        if not isinstance(item, dict) or not isinstance(item.get("name"), str):
            continue
        windows = item.get("window")
        first = windows[0] if isinstance(windows, list) and windows else None
        order = first.get("order") if isinstance(first, dict) else None
        if isinstance(order, str) and order:
            orders[item["name"]] = order
    return orders


def measure_statement(view_fqn: str, measure: str, group_by: str | None) -> str:
    """The count statement for one measure. ``view_fqn`` is the quoted name that
    ``sql_helpers.view_fqn`` wrote, so it is used as written."""
    selected = SQL("MEASURE({measure})").format(measure=Identifier(measure, quote=True))
    view = SQL(view_fqn)
    if group_by:
        dimension = Identifier(group_by, quote=True)
        inner = SQL(
            "SELECT {dimension}, {selected} AS m FROM {view} GROUP BY {dimension}"
        ).format(dimension=dimension, selected=selected, view=view)
    else:
        inner = SQL("SELECT {selected} AS m FROM {view}").format(
            selected=selected, view=view
        )
    return (
        SQL("SELECT COUNT(*) FROM ({inner})").format(inner=inner).render("databricks")
    )


def check_view_measures(
    run_sql: SqlRunner,
    view_fqn: str,
    measures: list[str],
    group_by: str | None = None,
    timing: bool = False,
    slow_s: float = 30.0,
    orders: Mapping[str, str] | None = None,
) -> dict[str, object]:
    """Run each measure once; return totals and a per-measure status map. ``orders`` maps a
    window measure to the dimension its window orders by; it is grouped by that dimension.
    """
    per_measure: dict[str, dict[str, object]] = {}
    failing = 0
    slow = 0
    not_checked = 0
    for name in measures:
        dimension = (orders or {}).get(name) or group_by
        started = time.perf_counter()
        try:
            outcome = run_sql(measure_statement(view_fqn, name, dimension))
        except TransientFailure as exc:
            # The connection failed after retries: not a verdict on the measure.
            not_checked += 1
            per_measure[name] = {"status": NOT_CHECKED, "error": str(exc)}
            continue
        seconds = time.perf_counter() - started
        entry: dict[str, object] = {"status": "ok"}
        if not outcome.get("success"):
            failing += 1
            entry = {"status": "fail", "error": error_text(outcome)}
        elif dimension:
            groups = first_cell(outcome.get("data"))
            entry["groups"] = (
                int(groups) if groups is not None and groups.isdigit() else None
            )
            if (orders or {}).get(name):
                entry["grouped_by"] = dimension
        if outcome.get("success") and timing and seconds > slow_s:
            entry["status"] = "slow"
            slow += 1
        if timing:
            entry["seconds"] = round(seconds, 2)
        per_measure[name] = entry
    return {
        "measures": len(measures),
        "failing": failing,
        "slow": slow,
        NOT_CHECKED: not_checked,
        "per_measure": per_measure,
    }
