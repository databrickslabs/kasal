"""Power BI bookmarks read from the report definition (``bookmarks/*.bookmark.json``).

A bookmark's ``explorationState`` holds the page it opens (``activeSection``), the state of
the report, page and visual filters (``filters.byExpr``), the selection of each slicer
(``visualContainers.<visual>.singleVisual.objects.merge.general[].properties.filter``) and
display state (hidden visuals and groups, spotlight, cross-highlight). ``options`` says
whether the bookmark applies data at all and whether it applies to selected visuals only.

What a dashboard can keep is the filter state. ``read_bookmarks`` returns it as predicates
(``pbi_filters``), together with every feature that has no counterpart, as notes.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field

from src.services.powerbi.scope.parts import PartTree, arr, obj, text_at
from src.services.powerbi.scope.report_reachability import load_visuals

from .pbi_filters import Predicate, UnsupportedFilter, parse_filter

_FILES = "bookmarks/*.bookmark.json"
_INDEX = "bookmarks/bookmarks.json"


@dataclass
class Bookmark:
    name: str
    display_name: str
    page_id: str
    #: Report filters, page filters and slicer selections: they filter the whole page.
    page_filters: list[Predicate] = field(default_factory=list)
    #: Filters on one visual, by visual id.
    visual_filters: dict[str, list[Predicate]] = field(default_factory=dict)
    #: Visuals the bookmark hides (directly or through their group).
    hidden: set[str] = field(default_factory=set)
    #: Filters that could not be translated, each with its reason.
    untranslated: list[str] = field(default_factory=list)
    #: Display features with no counterpart in a dashboard.
    notes: list[str] = field(default_factory=list)
    #: "Data" is off: the bookmark carries no filter state.
    display_only: bool = False
    #: Applies to selected visuals only, not to the page.
    selected_visuals: int = 0

    @property
    def has_filters(self) -> bool:
        return bool(self.page_filters or any(self.visual_filters.values()))


def _predicates(
    filters: object, into: list[Predicate], failed: list[str], scope: str
) -> None:
    for entry in arr(filters, "byExpr"):
        if not isinstance(entry, Mapping) or "filter" not in entry:
            continue  # a filter card without a selection restricts nothing
        try:
            predicate = parse_filter(entry.get("filter"))
        except UnsupportedFilter as error:
            kind = str(entry.get("type") or "filter")
            failed.append(f"{scope} {kind} filter not applied: {error}")
            continue
        if predicate is not None:
            into.append(predicate)
    failed.extend(
        f"{scope} filters stored {other} are not read"
        for other in (("byName", "byType"))
        if arr(filters, other)
    )


def _slicer_selection(state: object, into: list[Predicate], failed: list[str]) -> None:
    for entry in arr(state, "singleVisual", "objects", "merge", "general"):
        selection = obj(entry, "properties", "filter", "filter")
        if not selection:
            continue
        try:
            predicate = parse_filter(selection)
        except UnsupportedFilter as error:
            failed.append(f"slicer selection not applied: {error}")
            continue
        if predicate is not None:
            into.append(predicate)


def _group_members(tree: PartTree) -> dict[str, set[str]]:
    """Visual group -> the visuals in it, nested groups included."""
    parents = {v.name: v.parent for v in load_visuals(tree) if v.parent}
    members: dict[str, set[str]] = {}
    for visual in parents:
        group = parents.get(visual, "")
        seen: set[str] = set()
        while group and group not in seen:
            seen.add(group)
            members.setdefault(group, set()).add(visual)
            group = parents.get(group, "")
    return members


def _read(
    raw: Mapping[str, object], fallback_name: str, groups: Mapping[str, set[str]]
) -> Bookmark:
    state = obj(raw, "explorationState")
    options = obj(raw, "options")
    name = text_at(raw, "name") or fallback_name
    page_id = text_at(state, "activeSection") or ""
    bookmark = Bookmark(name, text_at(raw, "displayName") or name, page_id)
    bookmark.display_only = bool(options.get("suppressData"))
    if options.get("applyOnlyToTargetVisuals"):
        bookmark.selected_visuals = max(1, len(arr(options, "targetVisualNames")))
    if options.get("suppressActiveSection"):
        bookmark.notes.append(
            "does not switch page in Power BI ('Current page' is off)"
        )
    if bookmark.display_only:
        return bookmark
    _predicates(
        obj(state, "filters"), bookmark.page_filters, bookmark.untranslated, "report"
    )
    section = obj(state, "sections", page_id)
    _predicates(
        obj(section, "filters"), bookmark.page_filters, bookmark.untranslated, "page"
    )
    spotlight = highlight = 0
    for visual, visual_state in obj(section, "visualContainers").items():
        own: list[Predicate] = []
        _predicates(obj(visual_state, "filters"), own, bookmark.untranslated, "visual")
        if own:
            bookmark.visual_filters[str(visual)] = own
        _slicer_selection(visual_state, bookmark.page_filters, bookmark.untranslated)
        mode = text_at(visual_state, "singleVisual", "display", "mode")
        if mode == "hidden":
            bookmark.hidden.add(str(visual))
        spotlight += mode == "spotlight"
        highlight += "highlight" in obj(visual_state) or "highlight" in obj(
            visual_state, "singleVisual"
        )
    for group, group_state in obj(section, "visualContainerGroups").items():
        if obj(group_state).get("isHidden"):
            bookmark.hidden |= {str(group), *groups.get(str(group), set())}
    if spotlight:
        bookmark.notes.append("spotlight on a visual is not carried")
    if highlight:
        bookmark.notes.append("cross-highlight selection is not carried")
    return bookmark


def read_bookmarks(tree: PartTree) -> list[Bookmark]:
    """The bookmarks of a report that carry an exploration state, in the report's order."""
    groups = _group_members(tree)
    found: dict[str, Bookmark] = {}
    for path in tree.glob(_FILES):
        raw = tree.json(path)
        if "explorationState" not in raw:
            continue
        bookmark = _read(raw, path.rsplit("/", 1)[-1].split(".")[0], groups)
        found[bookmark.name] = bookmark
    order: list[str] = []
    for item in arr(tree.json(_INDEX), "items"):
        order += [str(child) for child in arr(item, "children")]
        name = text_at(item, "name")
        if name:
            order.append(name)
    order = list(dict.fromkeys(order))
    ranked = [found[name] for name in order if name in found]
    return ranked + [b for name, b in found.items() if name not in order]
