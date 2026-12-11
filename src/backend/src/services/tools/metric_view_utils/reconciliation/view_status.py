"""Every view a reconciliation was asked to compare ends with a status (pure, pandas).

A view is either ``compared`` (it has at least one compared cell, and figures) or
``not_compared`` with a ``reason`` a person can act on: the comparison failed (the error,
with its type when it is not a plain message), Power BI returned no rows, every measure was
left out (an error in Power BI, text instead of a number, a timeout), or no period on either
side is closed or in the reference years. (Rows on one side only are compared cells: they
mismatch.) A dry run is ``dry_run``. Without this a view with zero compared cells left the run with no error and no
reason ("not compared with Power BI", and nothing else).

The reasons carry counts and names, never values: they are safe under ``statistics_only``.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence

import pandas as pd

from ..raw_fields import as_int, as_map
from .mapping import UCMVMapping
from .periods import current_period
from .runner import PbiRunReport

COMPARED = "compared"
NOT_COMPARED = "not_compared"
DRY_RUN = "dry_run"
STATUSES = (COMPARED, NOT_COMPARED, DRY_RUN)

# Plain messages Kasal raises itself; any other exception keeps its type in the reason
# (a bare "'comp_code'" from a KeyError says nothing).
_PLAIN_ERRORS = (RuntimeError, ValueError)


def error_reason(error: BaseException) -> str:
    """The reason of a view whose comparison raised ``error``."""
    text = str(error).strip()
    if isinstance(error, _PLAIN_ERRORS) and text:
        return text
    return f"{type(error).__name__}: {text}" if text else type(error).__name__


def failed(error: BaseException) -> dict[str, object]:
    """The entry of a view whose comparison raised: ``error`` as before, and a status."""
    reason = error_reason(error)
    return {"error": reason, "status": NOT_COMPARED, "reason": reason}


def _cells(view: Mapping[str, object]) -> int:
    return as_int(as_map(view.get("summary")).get("cells_total"))


def finish(view: dict[str, object], reason_if_empty: str) -> dict[str, object]:
    """``view`` with its status: compared when it has a compared cell, otherwise not
    compared with ``reason_if_empty``."""
    if _cells(view) > 0:
        view["status"] = COMPARED
        view.pop("reason", None)
    else:
        view["status"] = NOT_COMPARED
        view["reason"] = reason_if_empty or "no cell could be compared"
    return view


def _left_out_reason(mapping: UCMVMapping, report: PbiRunReport) -> str:
    measures = [m.ucmv_measure for m in mapping.resolved_measures()]
    if not measures:
        return "the mapping has no measure Power BI can be queried for"
    left_out = report.left_out()
    if not set(measures) <= left_out:
        return ""
    parts = []
    errored = [m for m in measures if m in report.errored]
    text = [m for m in measures if m in report.text_values and m not in report.errored]
    timed_out = [m for m in measures if m in report.timed_out]
    if errored:
        first = report.errored[errored[0]]
        parts.append(f"{len(errored)} raise an error in Power BI (first: {first})")
    if text:
        parts.append(f"{len(text)} return text instead of a number in Power BI")
    if timed_out:
        parts.append(f"{len(timed_out)} timed out in Power BI")
    return f"every measure was left out: {'; '.join(parts)}"[:600]


def _period_reason(
    ucmv_df: pd.DataFrame, pbi_df: pd.DataFrame, reference_years: Sequence[object]
) -> str:
    """Neither side has a row in a comparable period (a row on one side only would be a
    compared, mismatching cell)."""
    periods = {str(p) for frame in (ucmv_df, pbi_df) for p in frame["period"]}
    years = (
        f" and in reference_years {list(reference_years)}" if reference_years else ""
    )
    return (
        f"none of the {len(periods)} period(s) on either side is closed{years} "
        f"(the open period {current_period()} is never compared)"
    )


def zero_cell_reason(
    ucmv_df: pd.DataFrame,
    pbi_df: pd.DataFrame,
    mapping: UCMVMapping,
    report: PbiRunReport,
    dimension_name: str,
    reference_years: Sequence[object],
) -> str:
    """Why a view with no compared cell has none, the first cause that applies."""
    left_out = _left_out_reason(mapping, report)
    if left_out:
        return left_out
    binding = mapping.binding
    if pbi_df.empty:
        return (
            f"Power BI returned no row for {binding.pbi_fact_table} grouped by "
            f"{dimension_name} and the period: every measure is blank there"
        )
    if "period" in ucmv_df.columns and "period" in pbi_df.columns:
        return _period_reason(ucmv_df, pbi_df, reference_years)
    return "no cell could be compared"


def overall(views: Mapping[str, Mapping[str, object]]) -> dict[str, object]:
    """The run's totals over the views that have a summary, and the status counts."""
    summaries = [as_map(v["summary"]) for v in views.values() if "summary" in v]

    def total(key: str) -> int:
        return sum(as_int(s.get(key)) for s in summaries)

    cells_total, cells_aligned = total("cells_total"), total("cells_aligned")
    return {
        "views": len(views),
        "views_scored": len(summaries),
        "views_by_status": status_counts(views),
        "measures_at_100": total("measures_at_100"),
        "total_measures": total("total_measures"),
        "measures_timed_out": total("measures_timed_out"),
        "measures_pbi_error": total("measures_pbi_error"),
        "measures_pbi_text": total("measures_pbi_text"),
        "cells_total": cells_total,
        "cells_aligned": cells_aligned,
        "overall_cell_pct": (
            round(100 * cells_aligned / cells_total, 2) if cells_total else 0.0
        ),
    }


def status_counts(views: Mapping[str, object]) -> dict[str, int]:
    """``{status: views}``; a view without a status counts as not compared."""
    counts = {status: 0 for status in STATUSES}
    for view in views.values():
        status = str(as_map(view).get("status") or NOT_COMPARED)
        counts[status] = counts.get(status, 0) + 1
    return {status: n for status, n in counts.items() if n or status != DRY_RUN}


def unreported(asked: Iterable[str], views: Mapping[str, object]) -> list[str]:
    """The views that were asked for and have no entry: always empty (the invariant)."""
    return sorted(set(asked) - set(views))


NOT_DEPLOYED = "not_deployed"
_NO_MAPPING = "not part of the comparison: no reconciliation mapping was built or given"


def _compared_entry(report: Mapping[str, object]) -> dict[str, object]:
    summary = as_map(report.get("summary"))
    return {
        "status": COMPARED,
        "measures": as_int(summary.get("total_measures")),
        "cells": as_int(summary.get("cells_total")),
        "measures_pbi_error": as_int(summary.get("measures_pbi_error")),
        "measures_pbi_text": as_int(summary.get("measures_pbi_text")),
    }


def run_statuses(output: Mapping[str, object]) -> dict[str, object]:
    """Per view of a verify-numbers output (``yaml``), its reconciliation status:
    ``compared`` with counts, ``not_deployed`` or ``not_compared`` with a reason. Every
    view of ``yaml`` gets one, and so does every view the warehouse refused
    (``deploy_refused``, out of ``yaml``): ``not_deployed`` with its error. ``counts`` adds
    them up.

    Read from the final ``reconciliation`` first, then the last cycle's deploy failures,
    mapping gaps, comparison errors and not-compared reasons."""
    report_views = as_map(as_map(output.get("reconciliation")).get("views"))
    cycles = output.get("cycles")
    last = as_map(cycles[-1]) if isinstance(cycles, list) and cycles else {}
    failures = as_map(last.get("deploy_failures"))
    errors = as_map(last.get("reconcile_errors"))
    not_compared = as_map(last.get("not_compared"))
    views: dict[str, dict[str, object]] = {}
    for view, refusal in as_map(output.get("deploy_refused")).items():
        reason = as_map(refusal).get("error") or failures.get(view) or "refused"
        views[view] = {"status": NOT_DEPLOYED, "reason": str(reason)}
    for view, skipped in as_map(output.get("deploy_not_sent")).items():
        reason = as_map(skipped).get("reason") or failures.get(view) or "not sent"
        views[view] = {"status": NOT_DEPLOYED, "reason": str(reason)}
    for view in as_map(output.get("yaml")):
        if view in views:
            continue
        report = as_map(report_views.get(view))
        if _cells(report) > 0:
            views[view] = _compared_entry(report)
            continue
        deploy_error = str(failures.get(view) or "")
        if deploy_error:
            views[view] = {"status": NOT_DEPLOYED, "reason": deploy_error}
            continue
        reason = (
            report.get("reason")
            or report.get("error")
            or errors.get(view)
            or not_compared.get(view)
            or failures.get(f"mapping:{view}")
            or _NO_MAPPING
        )
        views[view] = {"status": NOT_COMPARED, "reason": str(reason)}
    counts: dict[str, int] = {}
    for entry in views.values():
        status = str(entry["status"])
        counts[status] = counts.get(status, 0) + 1
    return {"views": views, "counts": counts}
