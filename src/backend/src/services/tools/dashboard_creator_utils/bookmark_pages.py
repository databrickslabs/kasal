"""The page a bookmark with a filter state becomes: two ways to build it.

* ``filter_page``: an interactive copy. The widgets read the metric views as on the
  original page, and the bookmark's selections are the **default values** of filter widgets
  on the copy (AI/BI dashboards: "Set default filter values" in "Use dashboard filters").
  The page's slicer filters are repeated, so the reader can go on filtering. Possible when
  every filter of the bookmark is a choice of text values of one column and applies to the
  whole page; a default is a starting state, the reader can change it.
* ``static_page``: the fallback for everything a filter widget cannot hold (comparisons,
  ranges, exclusions, ``AND`` / ``OR``, numbers and dates, filters on one visual). Each
  widget reads its own SQL dataset with the bookmark's filters in the ``WHERE`` clause.

Both return ``(layout, lost)``: the page layout and what was lost building it.
"""

from __future__ import annotations

from collections.abc import Mapping
from functools import partial

from .bookmarks import Bookmark
from .build import Built, _filters_for_page, _Grid, _widget_for, safe_name
from .dimensions import Dimensions
from .filters import preset_filter_widget
from .pbi_filters import Selection
from .visual_types import rule_for
from .widgets import METRIC_VIEW

_FILTER_SIZE = (2, 2)

Layout = list[dict[str, object]]


def _shown(
    bookmark: Bookmark, visuals: list[Mapping[str, object]]
) -> tuple[list[Mapping[str, object]], int]:
    """The visuals a copy of the page shows, and how many the bookmark hides."""
    shown: list[Mapping[str, object]] = []
    hidden = 0
    for m in visuals:
        status = rule_for(str(m.get("visual_type") or "")).status
        if status in ("decorative", "unsupported") or not m.get("ucmv_view"):
            continue
        if str(m.get("visual_id") or "") in bookmark.hidden:
            hidden += 1
            continue
        shown.append(m)
    return shown, hidden


def _hidden_note(hidden: int) -> list[str]:
    if not hidden:
        return []
    return [f"{hidden} visual(s) the bookmark hides are left out of the copy"]


def selections(bookmark: Bookmark, mode: str) -> list[Selection] | None:
    """The bookmark's filters as filter-widget defaults; None when one of them cannot be
    one (then the page is built as a static copy)."""
    if mode != METRIC_VIEW or any(bookmark.visual_filters.values()):
        return None
    chosen: list[Selection] = []
    for predicate in bookmark.page_filters:
        if predicate.selection is None:
            return None
        chosen.append(predicate.selection)
    columns = [selection.column for selection in chosen]
    if not chosen or len(set(columns)) != len(columns):
        return None  # two filters on one column: one widget cannot hold both
    return chosen


def filter_page(
    bookmark: Bookmark,
    chosen: list[Selection],
    tag: str,
    source: str,
    visuals: list[Mapping[str, object]],
    slicers: list[Mapping[str, object]],
    built: Built,
    dimensions: Dimensions,
) -> tuple[Layout, list[str]]:
    """The interactive copy of ``source``: its widgets on the metric views, the bookmark's
    selections as defaults of filter widgets, the page's other slicer filters repeated.
    """
    shown, hidden = _shown(bookmark, visuals)
    lost: list[str] = []
    kept: list[Mapping[str, object]] = []
    for m in shown:
        view = str(m.get("ucmv_view"))
        missing = [s.column for s in chosen if not dimensions.resolve(view, s.column)]
        if missing:
            names = ", ".join(str(column) for column in missing)
            lost.append(
                f"widget left out: its metric view has no known dimension for {names}"
            )
        else:
            kept.append(m)
    if not kept:
        return [], lost + _hidden_note(hidden)
    datasets = built.datasets
    page_views = {
        view: datasets.for_view(view)
        for view in sorted({str(m.get("ucmv_view")) for m in kept})
    }
    grid = _Grid()
    layout: Layout = []
    seen: set[str] = set()
    for selection in chosen:
        bindings = [
            (ds, dimensions.resolve(view, selection.column) or "")
            for view, ds in page_views.items()
        ]
        name = safe_name(f"f_{tag}{selection.column.name}")
        widget = preset_filter_widget(name, bindings, selection.values)
        layout.append({"widget": widget, "position": grid.place(*_FILTER_SIZE)})
        seen |= {dimension for _, dimension in bindings}
    repeated, _ = _filters_for_page(
        source, slicers, page_views, METRIC_VIEW, grid, seen, tag
    )
    layout += repeated
    grid.new_row()
    for m in kept:
        entry, outcome, _ = _widget_for(m, datasets, grid, tag=tag)
        if entry:
            layout.append(entry)
        else:
            lost.append(f"widget left out: {outcome['note']}")
    return layout, lost + _hidden_note(hidden)


def static_page(
    bookmark: Bookmark,
    tag: str,
    visuals: list[Mapping[str, object]],
    built: Built,
    dimensions: Dimensions,
) -> tuple[Layout, list[str]]:
    """The static copy: every widget on its own SQL dataset, filtered as the bookmark is."""
    grid = _Grid()
    layout: Layout = []
    lost: list[str] = []
    shown, hidden = _shown(bookmark, visuals)
    for m in shown:
        visual_id, view = str(m.get("visual_id") or ""), str(m.get("ucmv_view") or "")
        predicates = bookmark.page_filters + bookmark.visual_filters.get(visual_id, [])
        clauses: list[str] = []
        for predicate in predicates:
            clause = predicate.render(partial(dimensions.resolve, view))
            if clause is None:
                missing = ", ".join(str(c) for c in predicate.columns)
                lost.append(
                    f"widget left out: its metric view has no known dimension for {missing}"
                )
                break
            clauses.append(clause)
        else:
            entry, outcome, _ = _widget_for(
                m,
                built.datasets,
                grid,
                where=" AND ".join(clauses) or None,
                tag=tag,
                filtered_views=frozenset(),  # a static page has no filter widget
            )
            if entry:
                layout.append(entry)
            else:
                lost.append(f"widget left out: {outcome['note']}")
    return layout, lost + _hidden_note(hidden)
