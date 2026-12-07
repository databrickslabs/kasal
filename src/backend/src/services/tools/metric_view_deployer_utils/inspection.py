"""Read-only inspection (``check`` mode) and the output summaries of both modes.

``check_one`` runs every measure of one view as a count; the summaries count statuses of the
per-view results so the tool's JSON output stays flat."""

from __future__ import annotations

from collections.abc import Mapping

from .definition import item_names
from .external_dimensions import NEEDS_DECISION, decisions_needed
from .measure_check import check_view_measures, window_orders
from .publish_handoff import handoff_section, is_on
from .sql_helpers import SqlRunner


def check_one(
    runner: SqlRunner,
    view_name: str,
    spec: Mapping[str, object],
    group_by: str | None,
    timing: bool,
    slow_s: float,
) -> dict[str, object]:
    """Run every measure of one view. ``group_by`` skips the view when the dimension is absent."""
    if group_by and group_by not in item_names(spec, "dimensions"):
        return {
            "status": "skipped",
            "view_name": view_name,
            "message": f"no dimension {group_by!r}",
        }
    report = check_view_measures(
        runner,
        view_name,
        item_names(spec, "measures"),
        group_by=group_by,
        timing=timing,
        slow_s=slow_s,
        orders=window_orders(spec),
    )
    status = "failing" if report["failing"] else "ok"
    return {"status": status, "view_name": view_name, **report}


_INSPECTION_STATUSES = (
    "verified",
    "differs",
    "external_additive_change",
    "not_metric_view",
    "missing",
    "ok",
    "failing",
    "skipped",
    "error",
)


def inspection_summary(
    results: Mapping[str, Mapping[str, object]],
) -> dict[str, object]:
    statuses = [r.get("status") for r in results.values()]
    summary: dict[str, object] = {"total": len(results)}
    for status in _INSPECTION_STATUSES:
        summary[status] = statuses.count(status)
    measures_failing = 0
    for r in results.values():
        failing = r.get("failing")
        if isinstance(failing, int):
            measures_failing += failing
    summary["measures_failing"] = measures_failing
    return summary


def deploy_summary(
    results: Mapping[str, Mapping[str, object]], dry_run: bool
) -> dict[str, object]:
    def count(status: str) -> int:
        return sum(1 for r in results.values() if r.get("status") == status)

    return {
        "total": len(results),
        "validated": count("validated"),
        "deployed": count("deployed"),
        "deployed_incomplete": count("deployed_incomplete"),
        "deployed_grants_incomplete": count("deployed_grants_incomplete"),
        "skipped": count("skipped"),
        NEEDS_DECISION: count(NEEDS_DECISION),
        "errors": count("error"),
        "dry_run": dry_run,
    }


def deploy_output(
    results: Mapping[str, Mapping[str, object]],
    dry_run: bool,
    yaml_specs: Mapping[str, object],
    publish_handoff: object = None,
) -> dict[str, object]:
    """The deploy mode's result. ``decisions_needed`` is there only when a view waits
    for a keep / overwrite decision, ``power_bi_publish_handoff`` only when the
    setting is on and the run deployed for real."""
    output: dict[str, object] = {
        "deployment_results": results,
        "summary": deploy_summary(results, dry_run),
        # Pass yaml_specs through so downstream steps (Genie Config Generator)
        # can pick them up via the 'yaml' key in flow injection
        "yaml": yaml_specs,
    }
    waiting = decisions_needed(results)
    if waiting:
        output["decisions_needed"] = waiting
    if is_on(publish_handoff) and not dry_run:
        output["power_bi_publish_handoff"] = handoff_section(results, yaml_specs)
    return output
