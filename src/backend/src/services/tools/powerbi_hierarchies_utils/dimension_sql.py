"""Unity Catalog SQL for Power BI hierarchies: a dimension view per hierarchy (with its
drill-down path) and a metadata table that documents every level.

Names come from a semantic model an untrusted party may author, so they reach the SQL only
as identifiers, literals or one-line comments (``powerbi_sql_text``).
"""

from __future__ import annotations

from collections.abc import Sequence

from src.services.tools.powerbi_sql_text import (
    Target,
    comment_text,
    sql_literal,
    stmt,
    values_row,
)
from src.utils.sql_compose import SQL, Identifier

from .models import DimensionSql, Hierarchy

_RULE = "-- ============================================================"

_METADATA_TABLE_COLUMNS = [
    "    hierarchy_name STRING COMMENT 'Name of the hierarchy',",
    "    table_name STRING COMMENT 'Source table containing the hierarchy',",
    "    level_order INT COMMENT 'Position in hierarchy (0 = top level)',",
    "    column_name STRING COMMENT 'Column name in the source table',",
    "    display_name STRING COMMENT 'Display name for the level',",
    "    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP() COMMENT 'When this record was created'",
]


def level_line(column: str, ordinal: int, name: str) -> str:
    """One view column for a hierarchy level, its name in a comment kept to one line.

    The comma comes BEFORE the comment: after it, the comment would swallow it, and
    the columns would run together (``a b`` reads as ``a`` aliased ``b``). Every level
    is followed by another column (``hierarchy_path``), so every line takes one.
    """
    column_ref = stmt("{col}", col=Identifier(column))
    return f"    {column_ref},  -- Level {ordinal}: {comment_text(name)}"


def generate_dimension_sql(
    hierarchies: Sequence[Hierarchy], target_catalog: str, target_schema: str
) -> DimensionSql:
    """The CREATE VIEW of each hierarchy, the metadata table's DDL and its INSERT."""
    target = Target(target_catalog, target_schema)
    dimension_views: list[str] = []
    metadata_inserts: list[str] = []
    for hier in hierarchies:
        dimension_views.append(_dimension_view(hier, target))
        metadata_inserts.extend(_metadata_rows(hier))
    metadata_table = target.object("_metadata_hierarchies")
    return {
        "dimension_views": dimension_views,
        "metadata_table_ddl": _metadata_table_ddl(metadata_table),
        "metadata_insert_sql": _metadata_insert_sql(metadata_table, metadata_inserts),
    }


def _hierarchy_path_expr(columns_ordered: Sequence[str]) -> str:
    """Every level, top first (``Country > Region > City``). It used to stop one level
    short."""
    if len(columns_ordered) > 1:
        path_parts = [
            stmt("CAST({col} AS STRING)", col=Identifier(col))
            for col in columns_ordered
        ]
        return "CONCAT(" + ", ' > ', ".join(path_parts) + ")"
    if len(columns_ordered) == 1:
        return stmt("CAST({col} AS STRING)", col=Identifier(columns_ordered[0]))
    return "''"


def _dimension_view(hier: Hierarchy, target: Target) -> str:
    """The dimension view of one hierarchy (Option B style)."""
    table_clean = hier["table"].replace(" ", "_").replace("-", "_")
    hier_name_clean = hier["name"].lower().replace(" ", "_").replace("-", "_")
    columns_sql = "\n".join(
        level_line(level["column"], level["ordinal"], level["name"])
        for level in hier["levels"]
    )
    columns_ordered = hier["columns_ordered"]
    hierarchy_path_expr = _hierarchy_path_expr(columns_ordered)
    drill_path = " → ".join([lvl["name"] for lvl in hier["levels"]])
    order_by = SQL(", ").join(Identifier(col) for col in columns_ordered)
    return "\n".join(
        [
            _RULE,
            comment_text(f"-- Hierarchy: {hier['name']}"),
            comment_text(f"-- Table: {hier['table']}"),
            comment_text(f"-- Drill-down path: {drill_path}"),
            f"-- Hidden: {hier['is_hidden']}",
            _RULE,
            stmt(
                "CREATE OR REPLACE VIEW {view} AS",
                view=target.object(f"dim_{table_clean}_{hier_name_clean}"),
            ),
            "SELECT DISTINCT",
            columns_sql,
            "    -- Hierarchy path for BI tools (drill-down navigation)",
            f"    {hierarchy_path_expr} AS hierarchy_path",
            stmt("FROM {source}", source=target.object(table_clean)),
            stmt("ORDER BY {order};", order=order_by),
        ]
    )


def _metadata_rows(hier: Hierarchy) -> list[str]:
    """The metadata VALUES row of each level of one hierarchy."""
    return [
        values_row(
            sql_literal(hier["name"]),
            sql_literal(hier["table"]),
            str(level["ordinal"]),
            sql_literal(level["column"]),
            sql_literal(level["name"]),
        )
        for level in hier["levels"]
    ]


def _metadata_table_ddl(metadata_table: Identifier) -> str:
    return "\n".join(
        [
            _RULE,
            "-- Hierarchy Metadata Table",
            "-- Stores Power BI hierarchy definitions for documentation and tooling",
            _RULE,
            stmt("CREATE TABLE IF NOT EXISTS {table} (", table=metadata_table),
            *_METADATA_TABLE_COLUMNS,
            ")",
            "COMMENT 'Metadata table documenting Power BI hierarchies migrated to Unity Catalog';",
        ]
    )


def _metadata_insert_sql(
    metadata_table: Identifier, metadata_inserts: list[str]
) -> str:
    """One INSERT of every level (Option C style)."""
    if not metadata_inserts:
        return "-- No hierarchies to insert"
    values_str = ",\n    ".join(metadata_inserts)
    return "\n".join(
        [
            "-- Insert hierarchy metadata",
            stmt("INSERT INTO {table}", table=metadata_table),
            "    (hierarchy_name, table_name, level_order, column_name, display_name)",
            "VALUES",
            f"    {values_str};",
        ]
    )
