"""The visual entries of the report references output (tool 78), with the visual's title.

A reference is what one visual binds: its id, page, type, name, fields and the title Power BI
shows (see ``visual_titles``). The output keeps the same entries per page, so the mapper and
the dashboard creator see the title the author set.

Two more facts are read from the visual's query, for the dashboard rebuild:

* ``roles``: the fields the visual shows, per role (``Category``, ``Y``, ``Rows``, ...), as their
  ``queryRef`` (``Table.Field``). A field the visual binds but no role lists is a visual-level
  filter; without roles every bound column was taken as shown.
* ``sync_group``: the name of a slicer's sync group (the same slicer kept in step on several
  pages), when it has one.

A visual group (a container of other visuals, no query of its own) has the type ``group``.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from .visual_titles import resolve_title


def visual_type_of(visual: Mapping[str, object]) -> str:
    """The ``visualType`` of a PBIR visual part; ``group`` for a visual group."""
    body = visual.get("visual")
    if isinstance(body, Mapping) and body.get("visualType"):
        return str(body["visualType"])
    return "group" if "visualGroup" in visual else "unknown"


def _single(config: Mapping[str, object]) -> Mapping[str, object]:
    """The visual body: PBIR ``visual``, or the legacy ``singleVisual``."""
    for key in ("visual", "singleVisual"):
        body = config.get(key)
        if isinstance(body, Mapping):
            return body
    return {}


def visual_roles(config: Mapping[str, object]) -> dict[str, list[str]]:
    """``{role: [queryRef, ...]}`` of the fields the visual shows (PBIR ``queryState`` or the
    legacy ``projections``); empty when the query lists none."""
    body = _single(config)
    query = body.get("query")
    state = query.get("queryState") if isinstance(query, Mapping) else None
    roles: dict[str, list[str]] = {}
    if isinstance(state, Mapping):
        for role, entry in state.items():
            projections = entry.get("projections") if isinstance(entry, Mapping) else []
            refs = [
                str(p["queryRef"])
                for p in (projections if isinstance(projections, list) else [])
                if isinstance(p, Mapping) and p.get("queryRef")
            ]
            if refs:
                roles[str(role)] = refs
        return roles
    legacy = body.get("projections")
    for role, items in legacy.items() if isinstance(legacy, Mapping) else []:
        refs = [
            str(p["queryRef"])
            for p in (items if isinstance(items, list) else [])
            if isinstance(p, Mapping) and p.get("queryRef")
        ]
        if refs:
            roles[str(role)] = refs
    return roles


def sync_group(config: Mapping[str, object]) -> str:
    """The slicer's sync group name ("" when it has none)."""
    group = _single(config).get("syncGroup")
    return str(group.get("groupName") or "") if isinstance(group, Mapping) else ""


def visual_reference(
    *,
    visual_id: object,
    page_id: object,
    visual_type: object,
    visual_name: object,
    measures: Sequence[str],
    tables: Sequence[str],
    columns: Sequence[str],
    config: Mapping[str, object],
) -> dict[str, object]:
    """One reference, with ``title`` (text, empty when none), ``title_shown``, the fields per
    role (``roles``) and a slicer's ``sync_group``."""
    title = resolve_title(config, measures, columns)
    reference: dict[str, object] = {
        "visual_id": visual_id,
        "page_id": page_id,
        "visual_type": visual_type,
        "visual_name": visual_name,
        "measures": measures,
        "tables": tables,
        "columns": columns,
        "title": title.text,
        "title_shown": title.shown,
        "roles": visual_roles(config),
    }
    group = sync_group(config)
    if group:
        reference["sync_group"] = group
    return reference


def visual_output(reference: Mapping[str, object]) -> dict[str, object]:
    """The entry a page lists in the output: the reference without page and name."""
    entry: dict[str, object] = {
        "visual_id": reference.get("visual_id"),
        "visual_type": reference.get("visual_type"),
        "measures": reference.get("measures", []),
        "tables": reference.get("tables", []),
        "columns": reference.get("columns", []),
        "title": reference.get("title", ""),
        "title_shown": reference.get("title_shown", True),
    }
    for key in ("roles", "sync_group"):
        if reference.get(key):
            entry[key] = reference[key]
    return entry
