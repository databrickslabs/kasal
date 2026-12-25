"""Bookmarks and drill-through pages of a Power BI report, rebuilt on the dashboard.

``build_with_features`` is ``build.build_dashboard`` plus what the report definition adds.
It returns the dashboard, the per-visual outcomes and one *feature outcome* per bookmark and
per drill-through field: ``feature``, ``name``, ``page``, ``status``, ``target``, ``note``.

**Bookmarks.** A dashboard has no saved-view object, so a bookmark with a filter state
becomes a page named after the bookmark (``bookmark_pages``):

* ``filter_page``: an interactive copy of its page; the bookmark's selections are the
  default values of filter widgets on it. Built when every filter is a choice of text
  values of one column (and ``bookmark_mode`` is not ``static_copy``).
* ``page_copy``: a static copy; every filter is fixed in the widgets' dataset queries.
* ``partial``: the copy (of either kind) exists, but a filter, a widget or a display
  feature was lost.
* ``unsupported``: nothing a dashboard can hold (visibility toggle, display-only bookmark,
  bookmark on selected visuals, a state equal to the page).
* ``unmapped``: a filter state that could not be rebuilt (the reason says why).
* ``skipped``: over the cap on bookmark pages.

**Drill-through.** AI/BI dashboards drill through without a link object: a reader
right-clicks a data point, picks "Drill to" and a page, and that page's visuals and
filters on the same dataset take the selection ("Use drill-through to filter data" in
"Use dashboard filters"). The detail page is therefore a normal page with a filter widget
on the drill-through field, reading the metric view the source visuals read. Statuses:

* ``drill_through``: the detail page has the filter, and visuals on other pages can drill
  to it (they read the same metric view, show the field, and are of a kind that drills).
* ``filter_widget``: the detail page has the filter, but no visual can drill to it with
  the field; the reader opens the page and picks the value.
* ``unsupported`` (a measure field), ``unmapped``.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from functools import partial

from src.services.powerbi.scope.parts import PartTree
from src.services.powerbi.scope.report_reachability import Page, load_pages

from .bookmark_pages import filter_page, selections, static_page
from .bookmarks import Bookmark, read_bookmarks
from .build import Built, Dashboard, Outcome, build_pages, safe_name
from .dimensions import Dimensions
from .filters import is_date_field
from .pbi_filters import Column
from .widgets import METRIC_VIEW, SQL

#: Bookmark pages built per dashboard; further bookmarks are reported as ``skipped``.
MAX_BOOKMARK_PAGES = 20
_NOTE_ITEMS = 4
#: ``bookmark_mode``: pre-set filter widgets where the bookmark allows it, or always the
#: static copy.
FILTER_DEFAULTS = "filter_defaults"
STATIC_COPY = "static_copy"
#: Widgets a reader can drill through from ("Use drill-through to filter data" lists the
#: visualizations; these are the ones of them this tool builds).
DRILL_SOURCES = frozenset({"area", "bar", "line", "pie", "scatter", "table"})

Feature = dict[str, str]


@dataclass
class Features:
    """Which extras to build, and the report definition they are read from."""

    report: PartTree
    bookmarks: bool = True
    drillthrough: bool = True
    bookmark_mode: str = STATIC_COPY
    #: Every dimension of each mapped metric view (``view_dimensions`` of the mapper).
    view_dimensions: Mapping[str, object] = field(default_factory=dict)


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


def _settle_drill(
    drill: _DrillField, name: str, page: str, status: str, note: str
) -> None:
    drill.feature = _feature("drillthrough", name, page, status, note=note)


def _drill_fields(
    pages: Mapping[str, Page],
    visuals: Mapping[str, list[Mapping[str, object]]],
    dimensions: Dimensions,
    mode: str,
) -> tuple[list[_DrillField], list[Mapping[str, object]]]:
    """Each drill-through field, settled or with the filter request that settles it."""
    fields: list[_DrillField] = []
    drill_requests: list[Mapping[str, object]] = []
    for page in pages.values():
        for name in page.drillthrough_fields:
            drill = _DrillField(page, name)
            fields.append(drill)
            settle = partial(_settle_drill, drill, name, page.name)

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
                drill_requests.append(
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
    return fields, drill_requests


def _drill_sources(
    drill: _DrillField, built: Built, dimensions: Dimensions
) -> dict[str, int]:
    """Per page, the visuals a reader can drill from with the field: built as a widget
    that drills, on a metric view the detail page reads, showing the field."""
    widgets = {o["visual_id"]: o["widget"] for o in built.outcomes}
    column = _column(drill.field)
    targets = set(_views(built.visuals.get(drill.page.name, [])))
    sources: dict[str, int] = {}
    for page, visuals in built.visuals.items():
        if page == drill.page.name:
            continue
        for m in visuals:
            view = str(m.get("ucmv_view") or "")
            dims = m.get("dimensions")
            used = dimensions.resolve(view, column)
            if (
                view in targets
                and used
                and isinstance(dims, list)
                and used in dims
                and widgets.get(str(m.get("visual_id") or "")) in DRILL_SOURCES
            ):
                sources[page] = sources.get(page, 0) + 1
    return sources


def _drill_feature(
    drill: _DrillField, added: bool, built: Built, dimensions: Dimensions
) -> Feature:
    page, dimension = drill.page.name, drill.dimension
    sources = _drill_sources(drill, built, dimensions)
    how = "added" if added else "already on the page (from a slicer)"
    note = f"detail page built; filter on {dimension!r} {how}"
    if sources:
        used_by = ", ".join(f"{n} on '{p}'" for p, n in sorted(sources.items()))
        status = "drill_through"
        note += (
            f"; readers drill from {used_by}: right-click a data point, 'Drill to', "
            "this page; the selection fills the filter"
        )
        if is_date_field(dimension):
            note += (
                "; a date field needs a date transformation on the source chart to "
                "drill reliably, and the charts here show the plain field"
            )
    else:
        status = "filter_widget"
        note += (
            "; no visual on another page can drill to it with this field (none reads "
            "the same metric view and shows the field in a chart or table), so the "
            "reader opens the page and picks the value"
        )
    feature = _feature("drillthrough", drill.field, page, status, page, note)
    # A published dashboard keeps filter values in its URL as f_<page>~<widget>=<value>.
    widget = safe_name(f"f_{page}_{dimension}")
    feature["url_parameter"] = f"f_{safe_name(f'page_{page}')}~{widget}"
    return feature


def _drill_features(
    fields: list[_DrillField],
    built: Built,
    dimensions: Dimensions,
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
        features.append(_drill_feature(drill, outcome is not None, built, dimensions))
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


def _add_bookmark_feature(
    features: list[Feature],
    bookmark: Bookmark,
    source: str,
    status: str,
    target: str,
    note: str,
) -> None:
    features.append(
        _feature("bookmark", bookmark.display_name, source, status, target, note)
    )


def _bookmark_features(
    bookmarks: list[Bookmark],
    pages: Mapping[str, Page],
    built: Built,
    dimensions: Dimensions,
    slicers: list[Mapping[str, object]],
    mode: str = FILTER_DEFAULTS,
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

        add = partial(_add_bookmark_feature, features, bookmark, source)

        if status:
            add(status, "", note)
            continue
        if copies >= MAX_BOOKMARK_PAGES:
            add("skipped", "", f"only {MAX_BOOKMARK_PAGES} bookmark pages are built")
            continue
        tag = f"bm{index}_"
        chosen = (
            selections(bookmark, built.datasets.mode) if mode != STATIC_COPY else None
        )
        if chosen and not bookmark.untranslated:
            layout, lost = filter_page(
                bookmark, chosen, tag, source, visuals, slicers, built, dimensions
            )
            done = "filter_page"
            fixed = (
                f"interactive copy of {source!r}: the bookmark's selection is the "
                "default value of its filter widgets"
            )
        else:
            layout, lost = static_page(bookmark, tag, visuals, built, dimensions)
            done = "page_copy"
            fixed = (
                f"copy of {source!r} with the bookmark's filters fixed in its datasets"
            )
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
        if lost:
            add("partial", title, f"{fixed}; {_some(lost)}")
        else:
            add(done, title, fixed)
    return features


# ── the build ────────────────────────────────────────────────────────────────


def build_with_features(
    mappings: list[Mapping[str, object]],
    slicers: list[Mapping[str, object]] | None = None,
    *,
    dataset_mode: str = METRIC_VIEW,
    features: Features | None = None,
    page_order: list[str] | None = None,
) -> tuple[Dashboard, list[Outcome], list[Feature]]:
    """``(dashboard, visual outcomes, feature outcomes)``.

    Without ``features`` (or with an empty report definition) this is ``build_dashboard``.
    """
    slicers = slicers or []
    if features is None or not features.report:
        built = build_pages(
            mappings, slicers, dataset_mode=dataset_mode, page_order=page_order
        )
        return built.dashboard, built.outcomes, []
    pages = load_pages(features.report)
    dimensions = Dimensions.of(mappings, slicers, features.view_dimensions)
    by_page: dict[str, list[Mapping[str, object]]] = {}
    for m in mappings:
        by_page.setdefault(str(m.get("page_name") or "Default"), []).append(m)
    drills: list[_DrillField] = []
    drill_requests: list[Mapping[str, object]] = []
    if features.drillthrough:
        mode = dataset_mode if dataset_mode in (METRIC_VIEW, SQL) else METRIC_VIEW
        drills, drill_requests = _drill_fields(pages, by_page, dimensions, mode)
    built = build_pages(
        mappings,
        slicers,
        dataset_mode=dataset_mode,
        extra_filters=drill_requests,
        page_order=page_order,
    )
    found = _drill_features(drills, built, dimensions)
    if features.bookmarks:
        found += _bookmark_features(
            read_bookmarks(features.report),
            pages,
            built,
            dimensions,
            slicers,
            features.bookmark_mode,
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
