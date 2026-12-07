"""Bookmarks and drill-through pages of a Power BI report, rebuilt on the dashboard.

``build_with_features`` is ``build.build_dashboard`` plus what the report definition adds.
It returns the dashboard, the per-visual outcomes and one *feature outcome* per bookmark and
per drill-through field: ``feature``, ``name``, ``page``, ``status``, ``target``, ``note``.

**Bookmarks.** The dashboard JSON this tool emits has pages, datasets and widgets; it has
no saved-view object. A bookmark with a filter state therefore becomes a copy of its page,
named after the bookmark, whose widgets read SQL datasets with the bookmark's filters in
the ``WHERE`` clause (the same grouped ``MEASURE()`` datasets as ``dataset_mode: sql``, so
measures are still evaluated by the metric view under the filter). Statuses:

* ``page_copy``: every filter applied to every widget of the page.
* ``partial``: the copy exists, but a filter, a widget or a display feature was lost.
* ``unsupported``: nothing a dashboard can hold (visibility toggle, display-only bookmark,
  bookmark on selected visuals, a state equal to the page).
* ``unmapped``: a filter state that could not be rebuilt (the reason says why).
* ``skipped``: over the cap on bookmark pages.

**Drill-through.** The emitted JSON has no link from a widget to another page and no way
to pass a value, so no link is built. The detail page is a normal page; it gets a filter
widget on the drill-through field. Statuses: ``filter_widget``, ``unsupported`` (a measure
field), ``unmapped``.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field

from src.services.powerbi.scope.parts import PartTree
from src.services.powerbi.scope.report_reachability import Page, load_pages

from .bookmarks import Bookmark, read_bookmarks
from .build import Built, Dashboard, Outcome, _Grid, _widget_for, build_pages, safe_name
from .pbi_filters import Column
from .report_items import norm
from .visual_types import rule_for
from .widgets import METRIC_VIEW, SQL

#: Bookmark pages built per dashboard; further bookmarks are reported as ``skipped``.
MAX_BOOKMARK_PAGES = 20
_NOTE_ITEMS = 4
_NO_LINK = (
    "no link from the source visuals: the dashboard JSON this tool emits has no widget-to-"
    "page link and no value passing, so the reader opens the page and picks the value"
)

Feature = dict[str, str]


@dataclass
class Features:
    """Which extras to build, and the report definition they are read from."""

    report: PartTree
    bookmarks: bool = True
    drillthrough: bool = True


@dataclass
class _Dimensions:
    """The metric view dimensions known from the mapper output, per view."""

    by_view: dict[str, dict[str, str]] = field(default_factory=dict)

    @classmethod
    def of(
        cls, mappings: list[Mapping[str, object]], slicers: list[Mapping[str, object]]
    ) -> _Dimensions:
        index = cls()
        for m in mappings:
            dims = m.get("dimensions")
            for dim in dims if isinstance(dims, list) else []:
                index._add(str(m.get("ucmv_view") or ""), str(dim), str(dim))
        for slicer in slicers:
            entries = slicer.get("fields")
            for entry in entries if isinstance(entries, list) else []:
                if not isinstance(entry, Mapping) or not entry.get("dimension"):
                    continue
                dim, column = str(entry["dimension"]), str(entry.get("column") or "")
                views = entry.get("views")
                for view in views if isinstance(views, list) else []:
                    index._add(str(view), dim, dim)
                    index._add(str(view), column.split(".")[-1], dim)
        return index

    def _add(self, view: str, name: str, dimension: str) -> None:
        if view and name:
            self.by_view.setdefault(view, {}).setdefault(norm(name), dimension)

    def resolve(self, view: str, column: Column) -> str | None:
        known = self.by_view.get(view, {})
        keys = (norm(column.name), norm(f"{column.table}_{column.name}"))
        return next((known[k] for k in keys if k in known), None)

    def views_by_dimension(
        self, column: Column, views: list[str]
    ) -> dict[str, list[str]]:
        found: dict[str, list[str]] = {}
        for view in views:
            dim = self.resolve(view, column)
            if dim:
                found.setdefault(dim, []).append(view)
        return found


def _feature(
    kind: str, name: str, page: str, status: str, target: str = "", note: str = ""
) -> Feature:
    return {
        "feature": kind,
        "name": name,
        "page": page,
        "status": status,
        "target": target,
        "note": note,
    }


def _some(items: list[str]) -> str:
    """The first few of ``items``, and how many more there are."""
    unique = list(dict.fromkeys(items))
    more = len(unique) - _NOTE_ITEMS
    return "; ".join(unique[:_NOTE_ITEMS]) + (f"; and {more} more" if more > 0 else "")


def _column(field_name: str) -> Column:
    table, _, rest = field_name.partition("[")
    return Column(table, rest[:-1] if rest.endswith("]") else rest)


def _views(visuals: list[Mapping[str, object]]) -> list[str]:
    return sorted({str(m.get("ucmv_view")) for m in visuals if m.get("ucmv_view")})


# ── drill-through ────────────────────────────────────────────────────────────


@dataclass
class _DrillField:
    page: Page
    field: str
    request_id: str = ""
    dimension: str = ""
    feature: Feature | None = None


def _drill_fields(
    pages: Mapping[str, Page],
    visuals: Mapping[str, list[Mapping[str, object]]],
    dimensions: _Dimensions,
    mode: str,
) -> tuple[list[_DrillField], list[Mapping[str, object]]]:
    """Each drill-through field, settled or with the filter request that settles it."""
    fields: list[_DrillField] = []
    requests: list[Mapping[str, object]] = []
    for page in pages.values():
        for name in page.drillthrough_fields:
            drill = _DrillField(page, name)
            fields.append(drill)

            def settle(status: str, note: str) -> None:
                drill.feature = _feature(
                    "drillthrough", name, page.name, status, note=note
                )

            on_page = visuals.get(page.name, [])
            if name in page.measure_fields:
                settle(
                    "unsupported", "drill-through on a measure: a filter needs a column"
                )
            elif not _views(on_page):
                settle(
                    "unmapped", "the detail page has no visual mapped to a metric view"
                )
            elif mode != METRIC_VIEW:
                settle("unmapped", "a filter widget needs metric-view datasets")
            else:
                by_dim = dimensions.views_by_dimension(_column(name), _views(on_page))
                if not by_dim:
                    settle(
                        "unmapped",
                        "no metric view on the detail page has a known dimension for it",
                    )
                    continue
                drill.dimension = max(by_dim, key=lambda d: (len(by_dim[d]), d))
                drill.request_id = f"drillthrough:{page.id}:{name}"
                requests.append(
                    {
                        "visual_id": drill.request_id,
                        "page_name": page.name,
                        "visual_type": "drillthrough",
                        "fields": [
                            {
                                "column": name,
                                "dimension": drill.dimension,
                                "views": by_dim[drill.dimension],
                            }
                        ],
                    }
                )
    return fields, requests


def _drill_features(
    fields: list[_DrillField],
    built: Built,
    dimensions: _Dimensions,
) -> list[Feature]:
    by_request = {o["visual_id"]: o for o in built.extra_outcomes}
    features: list[Feature] = []
    for drill in fields:
        if drill.feature is not None:
            features.append(drill.feature)
            continue
        page, name = drill.page, drill.field
        outcome = by_request.get(drill.request_id)
        if outcome is not None and outcome["status"] != "filter":
            features.append(
                _feature(
                    "drillthrough", name, page.name, "unmapped", note=outcome["note"]
                )
            )
            continue
        sources: dict[str, int] = {}
        column = _column(name)
        for source_page, visuals in built.visuals.items():
            if source_page == page.name:
                continue
            for m in visuals:
                view = str(m.get("ucmv_view") or "")
                dims = m.get("dimensions")
                used = dimensions.resolve(view, column)
                if used and isinstance(dims, list) and used in dims:
                    sources[source_page] = sources.get(source_page, 0) + 1
        used_by = ", ".join(f"{n} on '{p}'" for p, n in sorted(sources.items()))
        how = "added" if outcome is not None else "already on the page (from a slicer)"
        note = f"detail page built; filter on {drill.dimension!r} {how}; {_NO_LINK}"
        note += f"; source visuals using the field: {used_by}" if used_by else ""
        features.append(
            _feature("drillthrough", name, page.name, "filter_widget", page.name, note)
        )
    return features


# ── bookmarks ────────────────────────────────────────────────────────────────


def _unbuildable(
    bookmark: Bookmark, page: Page | None, visuals: list[Mapping[str, object]]
) -> tuple[str, str]:
    """``(status, note)`` when the bookmark gets no page; ``("", "")`` when it does."""
    if bookmark.display_only:
        return (
            "unsupported",
            "display-only bookmark ('Data' is off): no filter state to keep",
        )
    if bookmark.selected_visuals:
        count = bookmark.selected_visuals
        return (
            "unsupported",
            f"applies to {count} selected visual(s) only, not to the page: a dashboard "
            "page has one filter state",
        )
    if page is None:
        return "unmapped", "the bookmark's page is not in the report definition"
    if not visuals:
        return (
            "unmapped",
            f"its page {page.name!r} has no visual mapped to a metric view",
        )
    if bookmark.has_filters:
        return "", ""
    if bookmark.untranslated:
        return "unmapped", _some(bookmark.untranslated)
    if bookmark.hidden:
        return (
            "unsupported",
            f"visibility toggle: hides {len(bookmark.hidden)} visual(s) or group(s) and "
            "sets no filter; a dashboard has no show / hide state",
        )
    if bookmark.notes:
        return "unsupported", _some(bookmark.notes)
    return "unsupported", "same filter state as its page: nothing to keep"


def _bookmark_page(
    bookmark: Bookmark,
    index: int,
    visuals: list[Mapping[str, object]],
    built: Built,
    dimensions: _Dimensions,
) -> tuple[list[dict[str, object]], list[str]]:
    """The layout of the bookmark's page copy and what was lost building it."""
    grid = _Grid()
    layout: list[dict[str, object]] = []
    lost: list[str] = []
    hidden = 0
    for m in visuals:
        visual_id, view = str(m.get("visual_id") or ""), str(m.get("ucmv_view") or "")
        if rule_for(str(m.get("visual_type") or "")).status in (
            "decorative",
            "unsupported",
        ):
            continue
        if visual_id in bookmark.hidden:
            hidden += 1
            continue
        if not view:
            continue
        predicates = bookmark.page_filters + bookmark.visual_filters.get(visual_id, [])
        clauses: list[str] = []
        for predicate in predicates:
            clause = predicate.render(lambda column: dimensions.resolve(view, column))
            if clause is None:
                missing = ", ".join(str(c) for c in predicate.columns)
                lost.append(
                    f"widget left out: its metric view has no known dimension for {missing}"
                )
                break
            clauses.append(clause)
        else:
            tag = f"bm{index}_"
            entry, outcome, _ = _widget_for(
                m, built.datasets, grid, where=" AND ".join(clauses) or None, tag=tag
            )
            if entry:
                layout.append(entry)
            else:
                lost.append(f"widget left out: {outcome['note']}")
    if hidden:
        lost.append(f"{hidden} visual(s) the bookmark hides are left out of the copy")
    return layout, lost


def _bookmark_features(
    bookmarks: list[Bookmark],
    pages: Mapping[str, Page],
    built: Built,
    dimensions: _Dimensions,
) -> list[Feature]:
    features: list[Feature] = []
    names = {str(p["name"]) for p in built.pages}
    titles = {str(p["displayName"]) for p in built.pages}
    copies = 0
    for index, bookmark in enumerate(bookmarks, start=1):
        page = pages.get(bookmark.page_id)
        source = page.name if page else ""
        visuals = built.visuals.get(source, [])
        status, note = _unbuildable(bookmark, page, visuals)

        def add(status: str, target: str, note: str) -> None:
            features.append(
                _feature(
                    "bookmark", bookmark.display_name, source, status, target, note
                )
            )

        if status:
            add(status, "", note)
            continue
        if copies >= MAX_BOOKMARK_PAGES:
            add("skipped", "", f"only {MAX_BOOKMARK_PAGES} bookmark pages are built")
            continue
        layout, lost = _bookmark_page(bookmark, index, visuals, built, dimensions)
        lost = bookmark.untranslated + lost + bookmark.notes
        if not layout:
            add("unmapped", "", _some(lost) or "no widget of the page could be copied")
            continue
        title = bookmark.display_name
        if title in titles:
            title = f"{title} ({source} bookmark)"
        name = base = safe_name(f"page_bm_{bookmark.name}")
        suffix = 1
        while name in names:
            name, suffix = f"{base[:55]}_{suffix}", suffix + 1
        names.add(name)
        titles.add(title)
        copies += 1
        built.pages.append(
            {
                "name": name,
                "displayName": title,
                "pageType": "PAGE_TYPE_CANVAS",
                "layout": layout,
            }
        )
        fixed = f"copy of {source!r} with the bookmark's filters fixed in its datasets"
        if lost:
            add("partial", title, f"{fixed}; {_some(lost)}")
        else:
            add("page_copy", title, fixed)
    return features


# ── the build ────────────────────────────────────────────────────────────────


def build_with_features(
    mappings: list[Mapping[str, object]],
    slicers: list[Mapping[str, object]] | None = None,
    *,
    dataset_mode: str = METRIC_VIEW,
    features: Features | None = None,
) -> tuple[Dashboard, list[Outcome], list[Feature]]:
    """``(dashboard, visual outcomes, feature outcomes)``.

    Without ``features`` (or with an empty report definition) this is ``build_dashboard``.
    """
    slicers = slicers or []
    if features is None or not features.report:
        built = build_pages(mappings, slicers, dataset_mode=dataset_mode)
        return built.dashboard, built.outcomes, []
    pages = load_pages(features.report)
    dimensions = _Dimensions.of(mappings, slicers)
    by_page: dict[str, list[Mapping[str, object]]] = {}
    for m in mappings:
        by_page.setdefault(str(m.get("page_name") or "Default"), []).append(m)
    drills: list[_DrillField] = []
    requests: list[Mapping[str, object]] = []
    if features.drillthrough:
        mode = dataset_mode if dataset_mode in (METRIC_VIEW, SQL) else METRIC_VIEW
        drills, requests = _drill_fields(pages, by_page, dimensions, mode)
    built = build_pages(
        mappings, slicers, dataset_mode=dataset_mode, extra_filters=requests
    )
    found = _drill_features(drills, built, dimensions)
    if features.bookmarks:
        found += _bookmark_features(
            read_bookmarks(features.report), pages, built, dimensions
        )
    return built.dashboard, built.outcomes, found


def feature_coverage(features: list[Feature]) -> dict[str, object]:
    """Counts per feature and status."""
    by_feature: dict[str, dict[str, int]] = {}
    for entry in features:
        counts = by_feature.setdefault(entry["feature"], {})
        counts[entry["status"]] = counts.get(entry["status"], 0) + 1
    return {
        "total": len(features),
        "by_feature": {
            kind: dict(sorted(counts.items()))
            for kind, counts in sorted(by_feature.items())
        },
    }
