"""Optional result section: which deployed metric views are ready to publish to Power BI.

Off unless ``publish_handoff`` is set in the deployer's configuration. Guidance only:
Kasal calls nothing. The public documentation of the Databricks feature that publishes
a metric view to Power BI as a semantic model (Beta, read on 2026-12-07) describes
publishing from the workspace and through a Power BI task in a job; it names no REST
API, CLI or SDK call for it, so this step lists the views and tells the user where to
go. The checks below are the publishing requirements that page states and that can be
read from the YAML alone; the product applies more of them when it publishes.

Pure functions: no I/O.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping

from .definition import item_names, parse_yaml_spec

_ON = frozenset({"true", "1", "yes", "on"})

NEXT_STEP = (
    "Kasal does not publish to Power BI: it found no public API for this, so the step "
    "is yours. In the Databricks workspace, a workspace admin first turns on the "
    "preview for publishing metric views to Power BI on the Previews page (the feature "
    "is in Beta). Then publish to the Power BI service from Databricks as you would "
    "publish a table, choosing the metric view or its schema instead of a table and "
    "DirectQuery or Import as the dataset mode. For a scheduled publish, add a Power "
    "BI task to a job and name the metric view or its schema as the tables to update."
)
AFTER_PUBLISHING = (
    "If publishing adds dimensions to a metric view, the deployer's mode 'verify' "
    "reports the view as external_additive_change, and a redeploy keeps the added "
    "dimensions unless external_dimensions is set to 'overwrite'."
)
_NO_DIMENSION = "no dimension: a metric view needs at least one to be published"


def is_on(value: object) -> bool:
    """True for a configured ``true`` (a boolean, or the word as text)."""
    if isinstance(value, bool):
        return value
    return isinstance(value, str) and value.strip().lower() in _ON


def _has_dimension(result: Mapping[str, object], yaml_text: object) -> bool:
    spec = parse_yaml_spec(yaml_text) if isinstance(yaml_text, str) else None
    if spec is not None and item_names(spec, "dimensions"):
        return True
    kept = result.get("external_dimensions")
    return isinstance(kept, Mapping) and bool(kept.get("kept"))


def handoff_section(
    results: Mapping[str, Mapping[str, object]], yaml_specs: Mapping[str, object]
) -> dict[str, object]:
    """The ``power_bi_publish_handoff`` section of a deploy result."""
    ready: list[str] = []
    not_ready: list[dict[str, object]] = []
    measures: Counter[str] = Counter()
    for view in sorted(results):
        result = results[view]
        status = result.get("status")
        name = str(result.get("view_name") or view)
        if status != "deployed":
            not_ready.append({"view_name": name, "reason": f"status {status}"})
            continue
        if not _has_dimension(result, yaml_specs.get(view)):
            not_ready.append({"view_name": name, "reason": _NO_DIMENSION})
            continue
        ready.append(name)
        spec = parse_yaml_spec(str(yaml_specs.get(view) or "")) or {}
        measures.update(set(item_names(spec, "measures")))
    section: dict[str, object] = {
        "title": "Ready to publish to Power BI",
        "guidance_only": True,
        "ready": ready,
        "not_ready": not_ready,
        "next_step": NEXT_STEP,
        "after_publishing": AFTER_PUBLISHING,
    }
    shared = sorted(name for name, count in measures.items() if count > 1)
    if shared:
        section["shared_measure_names"] = shared
        section["shared_measure_names_note"] = (
            "these measure names are in more than one ready view; metric views that "
            "share a measure name cannot be published together"
        )
    return section
