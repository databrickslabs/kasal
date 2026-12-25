"""Markdown report of a Power BI field-parameter and calculation-group export.

The report lists the parsed model, the Unity Catalog config tables and their
INSERT statements (when requested), time-intelligence SQL examples (when
requested) and a summary. Sections are written in the order of the report.
"""

from dataclasses import dataclass
from typing import List, Optional, Sequence

from src.services.tools.powerbi_sql_text import (
    Row,
    Target,
    items_of,
    one_line_literal,
    sql_literal,
    stmt,
    values_row,
)


@dataclass(frozen=True)
class MarkdownReport:
    """The inputs of one markdown export: the parsed model and the tool options."""

    workspace_id: str
    dataset_id: str
    field_parameters: Sequence[Row]
    calculation_groups: Sequence[Row]
    referenced_measures: Sequence[Row]
    target_catalog: str
    target_schema: str
    include_sql_translation: bool
    include_metadata_tables: bool


def format_markdown_report(report: MarkdownReport) -> str:
    """Format the export as markdown (the ``output_format="markdown"`` result)."""
    output: List[str] = []
    _header(output, report)
    _field_parameter_section(output, report.field_parameters)
    _calculation_group_section(output, report.calculation_groups)
    _referenced_measure_section(output, report.referenced_measures)
    if report.include_metadata_tables:
        _config_table_section(output, report)
    if report.include_sql_translation and report.calculation_groups:
        _sql_translation_section(output, report.calculation_groups)
    _summary_section(output, report)
    return "\n".join(output)


def _int_of(value: object) -> int:
    """``int(value)`` for the parser's JSON values; other types raise as ``int`` does."""
    if isinstance(value, (int, float, str)):
        return int(value)
    raise TypeError(
        "int() argument must be a string, a bytes-like object or a real number, "
        f"not '{type(value).__name__}'"
    )


def _header(output: List[str], report: MarkdownReport) -> None:
    output.append(
        "# Power BI Field Parameters & Calculation Groups Extraction Results\n"
    )
    output.append(f"**Workspace ID**: `{report.workspace_id}`")
    output.append(f"**Dataset ID**: `{report.dataset_id}`")
    output.append(f"**Target**: `{report.target_catalog}.{report.target_schema}`\n")
    output.append(f"**Field Parameters Found**: {len(report.field_parameters)}")
    output.append(f"**Calculation Groups Found**: {len(report.calculation_groups)}")
    output.append(f"**Referenced Measures**: {len(report.referenced_measures)}\n")


def _field_parameter_section(
    output: List[str], field_parameters: Sequence[Row]
) -> None:
    if not field_parameters:
        return
    output.append("---\n")
    output.append("## Field Parameters\n")

    for fp in field_parameters:
        output.append(f"### {fp['name']}\n")
        if fp.get("associated_measure"):
            output.append(f"**Associated Measure**: `{fp['associated_measure']}`\n")

        output.append("**Items**:\n")
        output.append("| Ordinal | Label | Source Table | Source Measure |")
        output.append("|---------|-------|--------------|----------------|")
        output.extend(
            f"| {item['ordinal']} | {item['label']} | {item['source_table']} | {item['source_measure']} |"
            for item in items_of(fp)
        )
        output.append("")


def _calculation_group_section(
    output: List[str], calculation_groups: Sequence[Row]
) -> None:
    if not calculation_groups:
        return
    output.append("---\n")
    output.append("## Calculation Groups\n")

    for cg in calculation_groups:
        output.append(f"### {cg['name']}\n")
        output.append(f"**Precedence**: {cg['precedence']}\n")
        output.append("**Calculation Items**:\n")

        for item in items_of(cg):
            output.append(f"#### {item['name']}\n")
            output.append("```dax")
            output.append(str(item["expression"]))
            output.append("```\n")


def _referenced_measure_section(
    output: List[str], referenced_measures: Sequence[Row]
) -> None:
    if not referenced_measures:
        return
    output.append("---\n")
    output.append("## Referenced Measures (DAX)\n")

    for measure in referenced_measures:
        output.append(f"### {measure['name']}\n")
        output.append(f"**Table**: `{measure['table']}`\n")
        if measure.get("expression"):
            output.append("```dax")
            output.append(str(measure["expression"]))
            output.append("```\n")
        else:
            output.append("*Expression not found in model*\n")


def _config_table_section(output: List[str], report: MarkdownReport) -> None:
    output.append("---\n")
    output.append("## Unity Catalog SQL\n")
    target = Target(report.target_catalog, report.target_schema)
    _field_parameter_config(output, report.field_parameters, target)
    _calculation_group_config(output, report.calculation_groups, target)


def _field_parameter_config(
    output: List[str], field_parameters: Sequence[Row], target: Target
) -> None:
    output.append("### Field Parameters Config Table\n")
    output.append("```sql")
    fp_table = target.object("_config_field_parameters")
    output.append(stmt("CREATE TABLE IF NOT EXISTS {t} (", t=fp_table))
    output.append("    parameter_name STRING COMMENT 'Field parameter table name',")
    output.append("    label STRING COMMENT 'User-friendly display label',")
    output.append(
        "    source_table STRING COMMENT 'Source table containing the measure',"
    )
    output.append("    source_measure STRING COMMENT 'Measure name in source table',")
    output.append("    ordinal INT COMMENT 'Sort order',")
    output.append("    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP()")
    output.append(") COMMENT 'Configuration for Power BI field parameters';")
    output.append("```\n")

    if field_parameters:
        output.append("```sql")
        output.append(stmt("INSERT INTO {t} VALUES", t=fp_table))
        inserts = []
        for fp in field_parameters:
            for item in items_of(fp):
                # Model text reaches the script only as escaped literals,
                # and the ordinal (written unquoted) only as an int.
                row = values_row(
                    sql_literal(fp["name"]),
                    sql_literal(item["label"]),
                    sql_literal(item["source_table"]),
                    sql_literal(item["source_measure"]),
                    str(_int_of(item["ordinal"])),
                    "CURRENT_TIMESTAMP()",
                )
                inserts.append("    " + row)
        output.append(",\n".join(inserts) + ";")
        output.append("```\n")


def _calculation_group_config(
    output: List[str], calculation_groups: Sequence[Row], target: Target
) -> None:
    output.append("### Calculation Groups Config Table\n")
    output.append("```sql")
    cg_table = target.object("_config_calculation_groups")
    output.append(stmt("CREATE TABLE IF NOT EXISTS {t} (", t=cg_table))
    output.append("    group_name STRING COMMENT 'Calculation group name',")
    output.append("    item_name STRING COMMENT 'Calculation item name',")
    output.append("    dax_expression STRING COMMENT 'Original DAX expression',")
    output.append("    precedence INT COMMENT 'Calculation group precedence',")
    output.append("    ordinal INT COMMENT 'Sort order within group',")
    output.append("    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP()")
    output.append(") COMMENT 'Configuration for Power BI calculation groups';")
    output.append("```\n")

    if calculation_groups:
        output.append("```sql")
        output.append(stmt("INSERT INTO {t} VALUES", t=cg_table))
        inserts = []
        for cg in calculation_groups:
            for item in items_of(cg):
                row = values_row(
                    sql_literal(cg["name"]),
                    sql_literal(item["name"]),
                    one_line_literal(item["expression"]),
                    str(_int_of(cg["precedence"])),
                    str(_int_of(item["ordinal"])),
                    "CURRENT_TIMESTAMP()",
                )
                inserts.append("    " + row)
        output.append(",\n".join(inserts) + ";")
        output.append("```\n")


def _sql_translation_section(
    output: List[str], calculation_groups: Sequence[Row]
) -> None:
    output.append("---\n")
    output.append("## SQL Translation Patterns\n")
    output.append("*Equivalent SQL for common calculation group patterns:*\n")

    for cg in calculation_groups:
        cg_name = str(cg["name"])
        if "Time" in cg_name or "time" in cg_name.lower():
            output.append(f"### {cg_name} - SQL Equivalents\n")

            for item in items_of(cg):
                item_name = str(item["name"])
                output.append(f"**{item_name}**:\n")
                example = _time_intelligence_example(item_name)
                if example is not None:
                    output.append("```sql")
                    output.extend(example)
                    output.append("```\n")


def _time_intelligence_example(item_name: str) -> Optional[List[str]]:
    """The SQL example lines for a time-intelligence calculation item, if it has one."""
    upper = item_name.upper()
    if upper == "CURRENT":
        return [
            "-- Current: No date filter, use measure as-is",
            "SELECT SUM(measure_column) AS value FROM table_name;",
        ]
    if "YTD" in upper:
        return _period_example("YTD", "year", "start of year")
    if "MTD" in upper:
        return _period_example("MTD", "month", "start of month")
    if upper in ("PY", "PRIOR YEAR", "LY", "LAST YEAR"):
        return [
            "-- PY: Same period in prior year",
            "SELECT SUM(measure_column) AS value",
            "FROM table_name",
            "WHERE date_column >= DATEADD(year, -1, start_date)",
            "  AND date_column <= DATEADD(year, -1, end_date);",
        ]
    if "YOY" in upper or "YEAR OVER YEAR" in upper:
        return [
            "-- YoY %: Year-over-year percentage change",
            "WITH current_period AS (...),",
            "     prior_period AS (...)",
            "SELECT (current_value - prior_value) / NULLIF(prior_value, 0) AS yoy_pct;",
        ]
    return None


def _period_example(label: str, unit: str, start_text: str) -> List[str]:
    return [
        f"-- {label}: Filter from {start_text} to current date",
        "SELECT SUM(measure_column) AS value",
        "FROM table_name",
        f"WHERE date_column >= DATE_TRUNC('{unit}', CURRENT_DATE())",
        "  AND date_column <= CURRENT_DATE();",
    ]


def _summary_section(output: List[str], report: MarkdownReport) -> None:
    output.append("---\n")
    output.append("## Summary\n")
    output.append(f"- **Total Field Parameters**: {len(report.field_parameters)}")
    output.append(f"- **Total Calculation Groups**: {len(report.calculation_groups)}")
    output.append(
        f"- **Total Calculation Items**: {sum(len(items_of(cg)) for cg in report.calculation_groups)}"
    )
    output.append(f"- **Referenced Measures**: {len(report.referenced_measures)}")
