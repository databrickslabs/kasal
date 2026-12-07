"""Per-page status of a rebuilt report: visuals by status, features, screenshot differences.

One row per Power BI page, built from the per-visual outcomes (``build``), the feature
outcomes (``features``) and the page comparisons (``screenshots``). The migration report
renders these rows (``metric_view_utils/report_emitter``).
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from .build import coverage

PageRow = dict[str, object]


def _row(rows: dict[str, PageRow], page: str) -> PageRow:
    return rows.setdefault(
        page,
        {
            "page": page,
            "visuals": 0,
            "by_status": {},
            "migrated_pct": 0.0,
            "features": [],
            "screenshot": {},
        },
    )


def page_coverage(
    outcomes: list[dict[str, str]],
    features: list[dict[str, str]] | None = None,
    comparisons: Sequence[Mapping[str, object]] | None = None,
) -> list[PageRow]:
    """One row per page, in the order pages first appear."""
    rows: dict[str, PageRow] = {}
    grouped: dict[str, list[dict[str, str]]] = {}
    for outcome in outcomes:
        grouped.setdefault(outcome["page"], []).append(outcome)
    for page, items in grouped.items():
        summary = coverage(items)
        row = _row(rows, page)
        row["visuals"] = summary["total"]
        row["by_status"] = summary["by_status"]
        row["migrated_pct"] = summary["migrated_pct"]
    for feature in features or []:
        listed = _row(rows, feature.get("page") or "(report)")["features"]
        if isinstance(listed, list):
            listed.append(
                {
                    "feature": feature.get("feature", ""),
                    "name": feature.get("name", ""),
                    "status": feature.get("status", ""),
                }
            )
    for comparison in comparisons or []:
        differences = comparison.get("differences")
        _row(rows, str(comparison.get("page") or "(report)"))["screenshot"] = {
            "status": str(comparison.get("status") or ""),
            "reason": str(comparison.get("reason") or ""),
            "differences": len(differences) if isinstance(differences, list) else 0,
        }
    return list(rows.values())
