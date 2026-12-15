"""Synced slicers as global filters, and report pages with nothing rebuilt on them.

**Sync groups.** In Power BI a slicer can be kept in step on several pages (the "Sync slicers"
pane): every copy carries the same ``syncGroup`` name, and a choice on one page holds on the
others. A dashboard's equivalent is a filter on its global filters page
(``"pageType": "PAGE_TYPE_GLOBAL_FILTERS"``): it filters every dataset of every page that has the
field. So a sync group whose slicers sit on two or more pages, on one dimension, becomes one
filter widget there, bound to every metric-view dataset with that dimension; each slicer of
the group gets the outcome ``filter``. The difference is stated in its note: the global filter
also reaches pages that read a view with the dimension but had no copy of the slicer.

Needs metric-view datasets (a filter on a SQL dataset grouped per visual would re-aggregate);
in SQL mode, and for a group with no dataset that has the dimension, the slicers are left to
the page filters, which report them.

**Pages with nothing rebuilt.** A Power BI page whose visuals are all decorative or unmapped
would leave no dashboard page, and the report's structure would change under the reader. It is
kept as a page with one text widget that says nothing was rebuilt; the coverage report has the
reason for each of its visuals.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence

from .filters import filter_widget, slicer_fields

GLOBAL_PAGE = "global_filters"
_TEXT_HEIGHT = 2

Outcome = dict[str, str]
FieldKey = tuple[str, str, str]  # (page, visual id, column)


def _strings(value: object) -> list[str]:
    return [str(v) for v in value if v] if isinstance(value, list) else []


def _key(slicer: Mapping[str, object], column: str) -> FieldKey:
    page = str(slicer.get("page_name") or "Default")
    return page, str(slicer.get("visual_id") or ""), column


def synced_groups(
    slicers: Iterable[Mapping[str, object]],
) -> dict[tuple[str, str], list[tuple[Mapping[str, object], Mapping[str, object]]]]:
    """``{(sync group, dimension): [(slicer, field entry), ...]}`` of the groups on two or
    more pages."""
    groups: dict[
        tuple[str, str], list[tuple[Mapping[str, object], Mapping[str, object]]]
    ] = {}
    for slicer in slicers:
        group = str(slicer.get("sync_group") or "")
        if not group:
            continue
        for entry in slicer_fields(slicer):
            dim = str(entry.get("dimension") or "")
            if dim:
                groups.setdefault((group, dim), []).append((slicer, entry))
    return {
        key: members
        for key, members in groups.items()
        if len({str(s.get("page_name") or "Default") for s, _ in members}) > 1
    }


def global_filter_page(
    slicers: Sequence[Mapping[str, object]],
    datasets_by_view: Mapping[str, str],
    page_views: Mapping[str, set[str]] | None = None,
) -> tuple[dict[str, object] | None, list[Outcome], set[FieldKey]]:
    """``(global filters page or None, outcomes, slicer fields settled here)``.

    ``datasets_by_view``: the metric-view dataset of every view the dashboard reads;
    ``page_views``: the views the rebuilt widgets of each page read (a slicer on a page
    where none reads the dimension is said to filter nothing there).
    """
    page_views = page_views or {}
    layout: list[dict[str, object]] = []
    outcomes: list[Outcome] = []
    settled: set[FieldKey] = set()
    for (group, dim), members in sorted(synced_groups(slicers).items()):
        views = {v for _, entry in members for v in _strings(entry.get("views"))}
        datasets = sorted(
            {ds for view, ds in datasets_by_view.items() if view in views}
        )
        if not datasets:
            continue
        pages = sorted({str(s.get("page_name") or "Default") for s, _ in members})
        widget = filter_widget(f"gf_{_safe(group)}_{_safe(dim)}", dim, datasets)
        x = (len(layout) * 2) % 6
        y = (len(layout) * 2 // 6) * 2
        layout.append(
            {"widget": widget, "position": {"x": x, "y": y, "width": 2, "height": 2}}
        )
        spec = widget["spec"]
        kind = str(spec["widgetType"]) if isinstance(spec, dict) else "filter"
        note = (
            f"synced slicer (sync group {group!r}, {len(pages)} pages): one global filter "
            f"on {dim!r} over {len(datasets)} dataset(s); it also filters pages without "
            f"the slicer that read a view with {dim!r}"
        )
        for slicer, entry in members:
            column = str(entry.get("column") or "")
            settled.add(_key(slicer, column))
            on_page = page_views.get(str(slicer.get("page_name") or "Default"), set())
            here = (
                "" if on_page & views else "; no rebuilt widget on this page reads it"
            )
            outcomes.append(
                {
                    "visual_id": str(slicer.get("visual_id") or ""),
                    "page": str(slicer.get("page_name") or "Default"),
                    "visual_type": str(slicer.get("visual_type") or "slicer"),
                    "status": "filter",
                    "widget": kind,
                    "note": note + here,
                }
            )
    if not layout:
        return None, outcomes, settled
    page: dict[str, object] = {
        "name": GLOBAL_PAGE,
        "displayName": "Global filters",
        "pageType": "PAGE_TYPE_GLOBAL_FILTERS",
        "layout": layout,
    }
    return page, outcomes, settled


def is_settled(
    settled: set[FieldKey], slicer: Mapping[str, object], column: str
) -> bool:
    return _key(slicer, column) in settled


def _safe(text: str) -> str:
    return "".join(c if c.isalnum() else "_" for c in text)[:30].strip("_") or "x"


def text_page(name: str, page: str) -> dict[str, object]:
    """A report page with nothing rebuilt: its name and a line that says so."""
    lines = [
        f"## {page}",
        "Nothing on this Power BI page could be rebuilt; the coverage report gives "
        "the reason for each of its visuals.",
    ]
    layout = [
        {
            "widget": {
                "name": f"t_{name}_{i}",
                "multilineTextboxSpec": {"lines": [line]},
            },
            "position": {
                "x": 0,
                "y": i * _TEXT_HEIGHT,
                "width": 6,
                "height": _TEXT_HEIGHT,
            },
        }
        for i, line in enumerate(lines)
    ]
    return {
        "name": name,
        "displayName": page,
        "pageType": "PAGE_TYPE_CANVAS",
        "layout": layout,
    }
