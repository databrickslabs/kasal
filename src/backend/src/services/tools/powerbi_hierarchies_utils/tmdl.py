"""Hierarchies out of one table's TMDL (Tabular Model Definition Language).

TMDL hierarchy format::

    table 'Table Name'

        hierarchy 'Hierarchy Name'
            isHidden
            description: Some description
            level 'Level Name'
                column: ColumnName
            level 'Another Level'
                column: AnotherColumn
"""

from __future__ import annotations

import re

from .models import Hierarchy, HierarchyLevel

_TABLE = re.compile(r"table\s+(?:'([^']+)'|(\w+))")
# A hierarchy 'Name' (or Name) followed by its indented content.
_HIERARCHY = re.compile(
    r"^\s*hierarchy\s+(?:'([^']+)'|(\w+))\s*\n((?:\s+.*\n)*)", re.MULTILINE
)
_DESCRIPTION = re.compile(r"description:\s*(.+)")
_LEVEL = re.compile(
    r"level\s+(?:'([^']+)'|(\w+))\s*\n((?:\s+.*\n)*?(?=\s*level\s|\Z))",
    re.MULTILINE,
)
_COLUMN = re.compile(r"column:\s*(?:'([^']+)'|(\w+))")
# The date tables Power BI makes on its own (auto date/time).
_SYSTEM_TABLES = ("LocalDateTable", "DateTableTemplate")


def parse_tmdl_hierarchies(
    tmdl_content: str, skip_system_tables: bool, include_hidden: bool
) -> list[Hierarchy]:
    """The hierarchies of the table ``tmdl_content`` defines; a hierarchy without levels is
    left out, a hidden one unless ``include_hidden``, and a system date table's unless not
    ``skip_system_tables``."""
    table_match = _TABLE.match(tmdl_content.strip())
    if not table_match:
        return []
    table_name = table_match.group(1) or table_match.group(2)
    if skip_system_tables and any(name in table_name for name in _SYSTEM_TABLES):
        return []
    hierarchies: list[Hierarchy] = []
    for match in _HIERARCHY.finditer(tmdl_content):
        hier_name = match.group(1) or match.group(2)
        hier_content = match.group(3)
        is_hidden = "isHidden" in hier_content
        if not include_hidden and is_hidden:
            continue
        levels = _levels(hier_content)
        if levels:  # Only add hierarchies that have levels
            hierarchies.append(
                {
                    "id": f"{table_name}_{hier_name}",
                    "name": hier_name,
                    "table": table_name,
                    "is_hidden": is_hidden,
                    "description": _description(hier_content),
                    "levels": levels,
                    "columns_ordered": [lvl["column"] for lvl in levels],
                }
            )
    return hierarchies


def _description(hier_content: str) -> str | None:
    description_match = _DESCRIPTION.search(hier_content)
    return description_match.group(1).strip() if description_match else None


def _levels(hier_content: str) -> list[HierarchyLevel]:
    """The levels of one hierarchy block, in order, each with the column it reads."""
    levels: list[HierarchyLevel] = []
    for ordinal, level_match in enumerate(_LEVEL.finditer(hier_content)):
        column_match = _COLUMN.search(level_match.group(3))
        column_name = ""
        if column_match:
            column_name = column_match.group(1) or column_match.group(2)
        levels.append(
            {
                "name": level_match.group(1) or level_match.group(2),
                "ordinal": ordinal,
                "column": column_name,
                "description": None,
            }
        )
    return levels
