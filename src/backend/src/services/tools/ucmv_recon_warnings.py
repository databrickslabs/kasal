"""The run-level warnings of an iterative UCMV generation (``ucmv_iterative_recon``).

What a run skipped without failing, as texts for the answer's ``warnings`` (a headless run
lists them under ``tool_warnings``): source-layer views that were not created, a loop that
compared nothing, views not compared with Power BI, and views the warehouse refused. Each
names at most a few views; the per-view reasons stay in the answer's own fields.
"""

from __future__ import annotations

from collections.abc import Mapping

from src.services.tools.metric_view_utils.raw_fields import RawMap, as_map

_MAX_NAMES_IN_WARNING = 5

_NOTHING_COMPARED = {
    "deploy_failed": "no metric view was deployed, so nothing was compared with Power BI",
    "no_recon": "no cell was compared with Power BI",
}


def _named(names: list[str]) -> str:
    """The first few ``names``, and how many more there are."""
    shown = ", ".join(names[:_MAX_NAMES_IN_WARNING])
    more = len(names) - _MAX_NAMES_IN_WARNING
    return shown + (f" and {more} more" if more > 0 else "")


def refused_problems(refused: Mapping[str, object]) -> list[str]:
    """The warning for the views the warehouse refused, by name (not the ones never sent)."""
    if not refused:
        return []
    names = sorted(str(k) for k in refused)
    return [
        f"deploy: {len(names)} metric view(s) refused by the warehouse and not healed "
        f"({_named(names)}); they are left out of the definitions, each error is in "
        "deploy_refused"
    ]


def not_sent_problems(not_sent: Mapping[str, object]) -> list[str]:
    """The warning for the views never sent to the warehouse (no measure, or a TODO source):
    they were not refused, and no error from the warehouse is behind them."""
    if not not_sent:
        return []
    names = sorted(str(k) for k in not_sent)
    return [
        f"deploy: {len(names)} metric view(s) not sent to the warehouse (no measure, or a "
        f"source still a TODO placeholder) ({_named(names)}); the reasons are in "
        "deploy_not_sent"
    ]


def run_problems(layer_report: RawMap, stop_reason: str) -> list[str]:
    """What the loop skipped without failing, as texts for the answer's ``warnings``: the
    source-layer views that were not created (by name), and a loop that ended without
    comparing anything. The per-view reasons stay in ``cycles[].deploy_failures``."""
    problems: list[str] = []
    failures = sorted(str(table) for table in as_map(layer_report.get("failures")))
    if failures:
        problems.append(
            f"source layer: {len(failures)} view(s) not created ({_named(failures)}); "
            "the metric views that read them were not deployed or compared — "
            "see cycles[].deploy_failures for each reason"
        )
    if stop_reason in _NOTHING_COMPARED:
        problems.append(
            f"reconciliation: {_NOTHING_COMPARED[stop_reason]} "
            f"(stop_reason {stop_reason}) — see cycles[] for the reasons"
        )
    return problems


def uncompared_warning(status: RawMap) -> list[str]:
    """One warning naming the views that were not compared with Power BI (any reason)."""
    views = as_map(status.get("views"))
    names = sorted(
        v for v, entry in views.items() if as_map(entry).get("status") != "compared"
    )
    if not names:
        return []
    return [
        f"reconciliation: {len(names)} of {len(views)} view(s) not compared with Power BI "
        f"({_named(names)}) — see reconciliation_status for each reason"
    ]
