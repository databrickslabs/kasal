"""The dashboard creator's optional work, as the two steps its ``_run`` calls.

``read_extras`` settles the switches (their defaults live here, where the options are
read) and loads the report definition. ``coverage_result`` runs the screenshot comparison
when it is on and assembles the coverage part of the tool output.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field

from src.services.powerbi.scope.parts import PartTree
from src.services.tools.metric_view_utils.report_emitter import dashboard_coverage_lines

from .build import Dashboard, Outcome, coverage
from .features import (
    FILTER_DEFAULTS,
    STATIC_COPY,
    Feature,
    Features,
    feature_coverage,
)
from .page_compare import DEFAULT_VISION_MODEL, Comparison, decode_images
from .page_coverage import page_coverage
from .pbir_report import load_report, report_pages
from .screenshots import comparison_report, run_comparison


def flag(value: object, default: bool) -> bool:
    """A switch that may arrive as a bool or as text; ``default`` when it is not set."""
    if value is None or value == "":
        return default
    if isinstance(value, str):
        return value.strip().lower() in ("true", "1", "yes", "on")
    return bool(value)


@dataclass
class Extras:
    bookmarks: bool
    drillthrough: bool
    screenshots: bool
    #: The Power BI identity and ids, from the tool's configuration.
    powerbi: dict[str, object]
    workspace_id: str
    report_id: str
    lakeview_images: object
    vision_model: str
    report: PartTree
    #: Where the report definition came from, or why there is none.
    report_source: dict[str, object]
    #: ``filter_defaults`` or ``static_copy``: how a bookmark with a filter state is rebuilt.
    bookmark_mode: str = STATIC_COPY
    #: Every dimension of each mapped metric view, from the mapper output.
    view_dimensions: Mapping[str, object] = field(default_factory=dict)

    @property
    def features(self) -> Features:
        return Features(
            self.report,
            self.bookmarks,
            self.drillthrough,
            self.bookmark_mode,
            self.view_dimensions,
        )


def view_dimensions(raw: object) -> dict[str, object]:
    """``view_dimensions`` of the mapper output (``{metric view: [dimension, ...]}``);
    empty when the output has none (an older mapper, or a bare list of mappings)."""
    try:
        data = json.loads(raw) if isinstance(raw, str) else raw
    except ValueError:
        return {}
    found = data.get("view_dimensions") if isinstance(data, Mapping) else None
    return dict(found) if isinstance(found, Mapping) else {}


def read_extras(
    get: Callable[[str], object],
    config: Mapping[str, object],
    powerbi: dict[str, object],
    mapper_output: object = None,
) -> Extras:
    """``get`` reads an option (argument, else configuration); ``config`` is the tool's
    configuration, for the options that are never arguments; ``mapper_output`` is the
    mapper's output, for the dimensions of the mapped metric views."""
    bookmarks = flag(get("bookmark_pages"), True)
    drillthrough = flag(get("drillthrough_pages"), True)
    screenshots = flag(get("screenshot_comparison"), False)
    mode = str(get("bookmark_mode") or STATIC_COPY).strip().lower()
    workspace_id = str(config.get("workspace_id") or "")
    report_id = str(config.get("report_id") or "")
    wanted = bookmarks or drillthrough or screenshots
    report, source = load_report(
        get("report_definition_json") if wanted else None,
        # Only bookmarks and drill-through are worth a Fabric call of their own.
        powerbi if (bookmarks or drillthrough) else {},
        workspace_id,
        report_id,
    )
    return Extras(
        bookmarks=bookmarks,
        drillthrough=drillthrough,
        screenshots=screenshots,
        powerbi=powerbi,
        workspace_id=workspace_id,
        report_id=report_id,
        lakeview_images=config.get("lakeview_page_images_json"),
        vision_model=str(config.get("vision_model") or DEFAULT_VISION_MODEL),
        report=report,
        report_source=source,
        bookmark_mode=FILTER_DEFAULTS if mode == FILTER_DEFAULTS else STATIC_COPY,
        view_dimensions=view_dimensions(mapper_output),
    )


def coverage_result(
    extras: Extras,
    dashboard: Dashboard,
    outcomes: list[Outcome],
    features: list[Feature],
) -> dict[str, object]:
    """The coverage keys of the tool output. Runs the screenshot comparison when it is on;
    the comparison adds entries and never changes ``dashboard``."""
    comparisons: list[Comparison] | None = None
    if extras.screenshots:
        comparisons = run_comparison(
            powerbi_config=extras.powerbi,
            workspace_id=extras.workspace_id,
            report_id=extras.report_id,
            report_pages=report_pages(extras.report),
            dashboard_pages=[
                str(page.get("displayName") or "") for page in dashboard["pages"]
            ],
            lakeview_images=decode_images(extras.lakeview_images),
            model=extras.vision_model,
        )
    result: dict[str, object] = {
        "visual_coverage": coverage(outcomes),
        "page_coverage": page_coverage(outcomes, features, comparisons),
        "visual_outcomes": outcomes,
        "feature_coverage": feature_coverage(features),
        "feature_outcomes": features,
        "report_definition": extras.report_source,
    }
    if comparisons is not None:
        result["screenshot_comparison"] = comparison_report(comparisons)
    result["coverage_report"] = "\n".join(dashboard_coverage_lines(result))
    return result
