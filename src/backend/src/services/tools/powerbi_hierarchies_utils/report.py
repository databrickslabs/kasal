"""The markdown the hierarchies tool returns: the extraction results, or why there are none."""

from __future__ import annotations

from collections.abc import Sequence

from .models import DimensionSql, FetchError, Hierarchy, HierarchyRequest

#: What to tell the user when the Fabric API returns 404 (not a Fabric workspace).
#: The XMLA query is advice for the user's own client; this tool never runs it.
NOT_FABRIC_HELP = (
    "## ⚠️ Not a Fabric Workspace\n\n"
    "The Fabric API returned 404, indicating this workspace is not a Microsoft Fabric "
    "workspace or the semantic model ID is incorrect.\n\n"
    "**Alternative Approaches for Legacy Power BI Workspaces:**\n\n"
    "1. **XMLA Endpoint** (Premium/PPU):\n"
    "   - Connect via XMLA endpoint\n"
    "   - Use tools like DAX Studio or Tabular Editor\n"
    "   - Query: `SELECT * FROM $SYSTEM.TMSCHEMA_HIERARCHIES`\n\n"
    "2. **Power BI Desktop Export**:\n"
    "   - Download the PBIX file\n"
    "   - Open in Power BI Desktop\n"
    "   - Export to PBIP format (contains TMDL with hierarchies)\n\n"
    "3. **Migrate to Microsoft Fabric**:\n"
    "   - Upgrade workspace to Fabric capacity\n"
    "   - Re-run this tool with Fabric API access"
)

_UNAUTHORIZED_HELP = (
    "## ⚠️ Authentication Failed\n\n"
    "The Fabric API returned 401 Unauthorized.\n\n"
    "**Please ensure:**\n\n"
    "1. The Service Principal is registered in Azure AD\n"
    "2. The Service Principal has `SemanticModel.ReadWrite.All` API permission\n"
    "3. Admin consent has been granted for the permission\n"
    "4. The credentials (tenant_id, client_id, client_secret) are correct"
)

_FORBIDDEN_HELP = (
    "## ⚠️ Access Forbidden\n\n"
    "The Fabric API returned 403 Forbidden.\n\n"
    "**Possible causes:**\n\n"
    "1. The Service Principal lacks workspace access\n"
    "2. The semantic model has encrypted sensitivity labels\n"
    "3. The workspace capacity doesn't allow API access\n\n"
    "**Resolution:**\n"
    "- Add the Service Principal as a workspace member/contributor\n"
    "- Check sensitivity label settings on the semantic model"
)

# The help for each kind of error that has its own; any other kind is an "API Error".
_ERROR_HELP = {
    "not_fabric_workspace": NOT_FABRIC_HELP,
    "unauthorized": _UNAUTHORIZED_HELP,
    "forbidden": _FORBIDDEN_HELP,
}

_NO_HIERARCHIES = (
    "No hierarchies found in the semantic model.\n\n"
    "This could mean:\n"
    "- The model has no user-defined hierarchies\n"
    "- All hierarchies involve system tables (set skip_system_tables=False to include them)\n"
    "- All hierarchies are hidden (set include_hidden=True to include them)"
)


def _heading(request: HierarchyRequest) -> str:
    return (
        "# Power BI Hierarchies Extraction\n\n"
        f"**Workspace**: {request.workspace_id}\n"
        f"**Dataset**: {request.dataset_id}\n\n"
    )


def fetch_error_report(request: HierarchyRequest, error: FetchError) -> str:
    """Why the definition could not be read, and what to check."""
    help_text = _ERROR_HELP.get(error["_error"])
    if help_text is None:
        message = error.get("_message", "Unknown error")
        status = error.get("_status", "N/A")
        help_text = (
            "## ⚠️ API Error\n\n"
            "The Fabric API returned an error.\n\n"
            f"**Status Code**: {status}\n"
            f"**Message**: {message}\n\n"
            "**Troubleshooting:**\n"
            "1. Verify the workspace_id and dataset_id are correct\n"
            "2. Check Service Principal permissions\n"
            "3. Ensure the workspace is a Microsoft Fabric workspace"
        )
    return _heading(request) + help_text


def no_hierarchies_report(request: HierarchyRequest) -> str:
    return _heading(request) + _NO_HIERARCHIES


def format_output(
    request: HierarchyRequest,
    hierarchies: Sequence[Hierarchy],
    sql_output: DimensionSql,
) -> str:
    """The extraction results: each hierarchy and its levels, the SQL, and a summary."""
    output = [
        "# Power BI Hierarchies Extraction Results\n",
        f"**Workspace ID**: {request.workspace_id}",
        f"**Dataset ID**: {request.dataset_id}",
        f"**Target Location**: {request.target_catalog}.{request.target_schema}",
        f"**Hierarchies Found**: {len(hierarchies)}\n",
        "## Hierarchies\n",
    ]
    for hier in hierarchies:
        output.extend(_hierarchy_lines(hier))
    output.extend(_sql_lines(sql_output))
    output.extend(_summary_lines(hierarchies))
    return "\n".join(output)


def _hierarchy_lines(hier: Hierarchy) -> list[str]:
    drill_path = " → ".join([lvl["name"] for lvl in hier["levels"]])
    hidden_str = " (HIDDEN)" if hier["is_hidden"] else ""
    lines = [
        f"### {hier['name']}{hidden_str}",
        f"- **Table**: {hier['table']}",
        f"- **Levels**: {len(hier['levels'])}",
        f"- **Drill-down**: {drill_path}",
    ]
    if hier.get("description"):
        lines.append(f"- **Description**: {hier['description']}")
    lines.append("")
    lines.append("**Level Details:**")
    for level in hier["levels"]:
        lines.append(
            f"  {level['ordinal']}. **{level['name']}** → Column: `{level['column']}`"
        )
    lines.append("")
    return lines


def _sql_lines(sql_output: DimensionSql) -> list[str]:
    """Option B (the dimension views) and Option C (the metadata table)."""
    return [
        "## Option B: Dimension Views with Hierarchy Path\n",
        "```sql",
        "\n\n".join(sql_output["dimension_views"]),
        "```\n",
        "## Option C: Hierarchy Metadata Table\n",
        "### Table DDL\n",
        "```sql",
        sql_output["metadata_table_ddl"],
        "```\n",
        "### Insert Statements\n",
        "```sql",
        sql_output["metadata_insert_sql"],
        "```\n",
    ]


def _summary_lines(hierarchies: Sequence[Hierarchy]) -> list[str]:
    total_levels = sum(len(h["levels"]) for h in hierarchies)
    hidden_count = sum(1 for h in hierarchies if h["is_hidden"])
    tables = set(h["table"] for h in hierarchies)
    lines = [
        "## Summary\n",
        f"- **Total Hierarchies**: {len(hierarchies)}",
        f"- **Total Levels**: {total_levels}",
        f"- **Hidden Hierarchies**: {hidden_count}",
        f"- **Tables with Hierarchies**: {len(tables)}",
    ]
    for table in sorted(tables):
        hier_names = [h["name"] for h in hierarchies if h["table"] == table]
        lines.append(f"  - {table}: {', '.join(hier_names)}")
    return lines
