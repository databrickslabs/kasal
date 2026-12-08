"""Compare the deployed metric views with the reference SQL of a model.

``reference_answer`` returns a comparison answer in the shape the Power BI
reconciliation gives (``views`` and ``overall``), so ``build_record`` reads it
the same way. It adds ``"comparison": "reference_sql"``, and the record is
labelled as compared with the reference, never with Power BI.

A measure that is in no deployed view is not compared, and the answer names it
under ``not_checked`` with the reason. A measure whose statement fails carries
``error`` instead of its numbers, and its verdict says so. A measure with no
compared cell (every cell empty on both sides) carries ``not_compared`` with the
reason: it is never reported as matched.
"""

from __future__ import annotations

from typing import Any, Mapping

from kasal.sdk.benchmark.builder import Placement, measures_in_scope, placements_of
from kasal.sdk.benchmark.record import COMPARED_WITH_REFERENCE
from kasal.sdk.benchmark.reference import (
    ABS_TOL,
    REL_TOL,
    Cell,
    ReferenceCheck,
    ReferenceSpec,
    SqlError,
    SqlRows,
    align_cells,
    cells_of,
    reference_query,
    view_query,
)

__all__ = ["deployed_views", "reference_answer"]

#: How many differing cells an answer keeps per measure, for a reader to look at.
MAX_DIFFERENCES_KEPT = 20


def deployed_views(deploy: Mapping[str, Any]) -> dict[str, str]:
    """``{table: catalog.schema.view}`` of the views the deployer created."""
    results = deploy.get("deployment_results")
    if not isinstance(results, Mapping):
        return {}
    found: dict[str, str] = {}
    for table, body in results.items():
        if not isinstance(body, Mapping) or body.get("status") != "deployed":
            continue
        name = body.get("view_name")
        if isinstance(name, str) and name:
            found[str(table)] = name
    return found


def _describe(group: Cell, reference: float | None, view: float | None) -> str:
    where = ", ".join("NULL" if part is None else part for part in group) or "total"
    return f"{where}: reference {_shown(reference)}, view {_shown(view)}"


def _shown(value: float | None) -> str:
    return "NULL" if value is None else f"{value:.6g}"


def _measure_entry(
    executor: SqlRows, view: str, measure: str, checks: tuple[ReferenceCheck, ...]
) -> dict[str, Any]:
    """One measure's numbers, cell by cell over all its checks."""
    total = matching = empty = 0
    differences: list[dict[str, Any]] = []
    for check in checks:
        reference = cells_of(executor.rows(reference_query(check)), check.group_by)
        seen = cells_of(
            executor.rows(view_query(view, measure, check.group_by)), check.group_by
        )
        alignment = align_cells(reference, seen)
        total += alignment.cells
        matching += alignment.matching
        empty += alignment.empty_on_both
        for group, expected, actual in alignment.differences:
            differences.append(
                {
                    "check": check.name,
                    "group": ["NULL" if part is None else part for part in group],
                    "reference": expected,
                    "view": actual,
                }
            )
    if total == 0:
        # Nothing to compare: says so, and is not a match.
        return {
            "cells_total": 0,
            "cells_aligned": 0,
            "empty_on_both": empty,
            "pct_aligned": None,
            "classification": "",
            "differences": [],
            "not_compared": (
                f"no cell is compared: all {empty} cells are empty on both sides "
                "(NULL in the reference and in the view, or no row in either)"
                if empty
                else "the reference and the view return no cell"
            ),
        }
    first = differences[0] if differences else None
    classification = ""
    if first is not None:
        classification = (
            f"{len(differences)} of {total} cells differ from the reference SQL; "
            f"first, {first['check']}: "
            + _describe(tuple(first["group"]), first["reference"], first["view"])
        )
    return {
        "pct_aligned": 100.0 * matching / total,
        "cells_total": total,
        "cells_aligned": matching,
        "empty_on_both": empty,
        "classification": classification,
        "differences": differences[:MAX_DIFFERENCES_KEPT],
    }


def _placement_of(
    placed: Mapping[str, list[Placement]], power_bi: str, given: str
) -> Placement | None:
    found = placed.get(power_bi) or placed.get(given) or []
    return found[0] if found else None


def reference_answer(
    *,
    generator: Mapping[str, Any],
    deploy: Mapping[str, Any],
    spec: ReferenceSpec,
    executor: SqlRows,
) -> dict[str, Any]:
    """The comparison of the deployed views with the reference checks of a model.

    Args:
        generator: The metric view generator's answer.
        deploy: The deployer's answer in mode ``deploy``: the view names.
        spec: The model's reference checks.
        executor: Runs the statements, on the warehouse that holds the views.

    Raises:
        ReferenceSpecError: a view name in the deployer's answer is not three parts.
    """
    placed = placements_of(generator)
    given = dict(measures_in_scope(generator))
    views = deployed_views(deploy)
    report: dict[str, Any] = {}
    not_in_model: list[str] = []
    not_checked: list[dict[str, str]] = []
    for power_bi, checks in spec.measures.items():
        if power_bi not in given:
            not_in_model.append(power_bi)
            continue
        place = _placement_of(placed, power_bi, given[power_bi])
        if place is None:
            not_checked.append(
                {"measure": power_bi, "reason": "it is in no table of the metric views"}
            )
            continue
        if place.table not in views:
            not_checked.append(
                {"measure": power_bi, "reason": "its view is not deployed"}
            )
            continue
        body = report.setdefault(
            place.table, {"view": views[place.table], "measures": {}}
        )
        try:
            entry = _measure_entry(executor, views[place.table], place.measure, checks)
        except SqlError as error:
            entry = {"error": str(error)}
        body["measures"][place.measure] = entry
    cells_total = sum(
        measure.get("cells_total", 0)
        for body in report.values()
        for measure in body["measures"].values()
    )
    cells_aligned = sum(
        measure.get("cells_aligned", 0)
        for body in report.values()
        for measure in body["measures"].values()
    )
    empty_on_both = sum(
        measure.get("empty_on_both", 0)
        for body in report.values()
        for measure in body["measures"].values()
    )
    return {
        "comparison": COMPARED_WITH_REFERENCE,
        "reference_model": spec.model,
        "reference_source": spec.source,
        "not_in_model": sorted(not_in_model),
        "not_checked": not_checked,
        "tolerance": {"relative": REL_TOL, "absolute": ABS_TOL},
        "views": report,
        "overall": {
            "cells_total": cells_total,
            "cells_aligned": cells_aligned,
            "empty_on_both": empty_on_both,
            "pct_aligned": (
                100.0 * cells_aligned / cells_total if cells_total else None
            ),
        },
    }
