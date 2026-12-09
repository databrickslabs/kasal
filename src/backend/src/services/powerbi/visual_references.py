"""The visual entries of the report references output (tool 78), with the visual's title.

A reference is what one visual binds: its id, page, type, name, fields and the title Power BI
shows (see ``visual_titles``). The output keeps the same entries per page, so the mapper and
the dashboard creator see the title the author set.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from .visual_titles import resolve_title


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
    """One reference, with ``title`` (text, empty when none) and ``title_shown``."""
    title = resolve_title(config, measures, columns)
    return {
        "visual_id": visual_id,
        "page_id": page_id,
        "visual_type": visual_type,
        "visual_name": visual_name,
        "measures": measures,
        "tables": tables,
        "columns": columns,
        "title": title.text,
        "title_shown": title.shown,
    }


def visual_output(reference: Mapping[str, object]) -> dict[str, object]:
    """The entry a page lists in the output: the reference without page and name."""
    return {
        "visual_id": reference.get("visual_id"),
        "visual_type": reference.get("visual_type"),
        "measures": reference.get("measures", []),
        "tables": reference.get("tables", []),
        "columns": reference.get("columns", []),
        "title": reference.get("title", ""),
        "title_shown": reference.get("title_shown", True),
    }
