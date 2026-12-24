"""The Databricks SQL script of a Power BI field-parameter export (``output_format="sql"``).

Sections 1 and 2 (config tables, measure definitions) and the header and summary
are written here; the KPI views (sections 3 to 7) are in ``kpi_views``.
"""

from __future__ import annotations

from typing import Callable, List, Optional, Sequence

from src.services.tools.powerbi_field_parameters_utils.kpi_views import kpi_view_lines
from src.services.tools.powerbi_sql_text import (
    Row,
    Target,
    comment,
    comment_text,
    items_of,
    one_line_literal,
    optional_text,
    sql_int,
    sql_literal,
    stmt,
    values_row,
)

Translate = Callable[[Optional[str], Optional[str]], str]
PatternFor = Callable[[str], str]


def build_sql_script(
    field_parameters: Sequence[Row],
    calculation_groups: Sequence[Row],
    referenced_measures: Sequence[Row],
    target_catalog: str,
    target_schema: str,
    translate: Translate,
    pattern_for: PatternFor,
) -> str:
    """The whole script: header, config tables, measures, KPI views and summary."""
    target = Target(target_catalog, target_schema)
    sql_lines: List[str] = []
    _header(sql_lines, target_catalog, target_schema)
    _field_parameter_table(sql_lines, field_parameters, target)
    _calculation_group_table(sql_lines, calculation_groups, target, pattern_for)
    _measure_table(sql_lines, referenced_measures, target, translate)
    kpi_view_lines(
        sql_lines,
        field_parameters,
        calculation_groups,
        referenced_measures,
        translate,
        target,
    )
    _summary(
        sql_lines, field_parameters, calculation_groups, referenced_measures, target
    )
    return "\n".join(sql_lines)


def _header(sql_lines: List[str], target_catalog: str, target_schema: str) -> None:
    sql_lines.append("-- ============================================================")
    sql_lines.append("-- POWER BI FIELD PARAMETERS & CALCULATION GROUPS")
    sql_lines.append("-- Comprehensive SQL Export (Option C: Full Flexibility)")
    sql_lines.append("-- ============================================================")
    sql_lines.append(comment_text(f"-- Target Catalog: {target_catalog}"))
    sql_lines.append(comment_text(f"-- Target Schema: {target_schema}"))
    sql_lines.append("--")
    sql_lines.append("-- This SQL provides:")
    sql_lines.append("--   1. Config tables for metadata storage")
    sql_lines.append("--   2. Measure definitions table (translated DAX)")
    sql_lines.append("--   3. Dynamic KPI selection view with time intelligence")
    sql_lines.append("--   4. Parameterized query templates for AI/BI Genie")
    sql_lines.append("-- ============================================================")
    sql_lines.append("")


def _field_parameter_table(
    sql_lines: List[str],
    field_parameters: Sequence[Row],
    target: Target,
) -> None:
    sql_lines.append("-- ==========================================")
    sql_lines.append("-- SECTION 1: CONFIGURATION TABLES")
    sql_lines.append("-- ==========================================")
    sql_lines.append("")
    table = target.object("_config_field_parameters")
    sql_lines.append(stmt("CREATE TABLE IF NOT EXISTS {table} (", table=table))
    sql_lines.append(
        "    parameter_name STRING COMMENT 'Field parameter name (e.g., KPI Selector)',"
    )
    sql_lines.append("    label STRING COMMENT 'User-friendly display label',")
    sql_lines.append(
        "    source_table STRING COMMENT 'Source table containing the measure',"
    )
    sql_lines.append(
        "    source_measure STRING COMMENT 'Measure name in source table',"
    )
    sql_lines.append("    ordinal INT COMMENT 'Display order',")
    sql_lines.append("    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP()")
    sql_lines.append(") COMMENT 'Power BI field parameter configuration';")
    sql_lines.append("")

    if field_parameters:
        sql_lines.append(stmt("INSERT INTO {table}", table=table))
        sql_lines.append(
            "(parameter_name, label, source_table, source_measure, ordinal)"
        )
        sql_lines.append("VALUES")
        inserts = []
        for fp in field_parameters:
            for item in items_of(fp):
                inserts.append(
                    values_row(
                        sql_literal(fp["name"]),
                        sql_literal(item["label"]),
                        sql_literal(item["source_table"]),
                        sql_literal(item["source_measure"]),
                        str(sql_int(item["ordinal"])),
                    )
                )
        sql_lines.append(",\n".join(inserts) + ";")
        sql_lines.append("")


def _calculation_group_table(
    sql_lines: List[str],
    calculation_groups: Sequence[Row],
    target: Target,
    pattern_for: PatternFor,
) -> None:
    table = target.object("_config_calculation_groups")
    sql_lines.append(stmt("CREATE TABLE IF NOT EXISTS {table} (", table=table))
    sql_lines.append("    group_name STRING COMMENT 'Calculation group name',")
    sql_lines.append("    item_name STRING COMMENT 'Time intelligence type',")
    sql_lines.append("    dax_expression STRING COMMENT 'Original DAX expression',")
    sql_lines.append("    sql_pattern STRING COMMENT 'SQL equivalent pattern',")
    sql_lines.append("    precedence INT COMMENT 'Calculation precedence',")
    sql_lines.append("    ordinal INT COMMENT 'Display order',")
    sql_lines.append("    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP()")
    sql_lines.append(") COMMENT 'Power BI calculation group configuration';")
    sql_lines.append("")

    if calculation_groups:
        sql_lines.append(stmt("INSERT INTO {table}", table=table))
        sql_lines.append(
            "(group_name, item_name, dax_expression, sql_pattern, precedence, ordinal)"
        )
        sql_lines.append("VALUES")
        inserts = []
        for cg in calculation_groups:
            for item in items_of(cg):
                sql_pattern = pattern_for(str(item["name"]))
                inserts.append(
                    values_row(
                        sql_literal(cg["name"]),
                        sql_literal(item["name"]),
                        one_line_literal(item["expression"]),
                        sql_literal(sql_pattern),
                        str(sql_int(cg["precedence"])),
                        str(sql_int(item["ordinal"])),
                    )
                )
        sql_lines.append(",\n".join(inserts) + ";")
        sql_lines.append("")


def _measure_table(
    sql_lines: List[str],
    referenced_measures: Sequence[Row],
    target: Target,
    translate: Translate,
) -> None:
    sql_lines.append("")
    sql_lines.append("-- ==========================================")
    sql_lines.append("-- SECTION 2: MEASURE DEFINITIONS")
    sql_lines.append("-- ==========================================")
    sql_lines.append("")

    table = target.object("_config_measures")
    sql_lines.append(stmt("CREATE TABLE IF NOT EXISTS {table} (", table=table))
    sql_lines.append("    measure_name STRING COMMENT 'Measure identifier',")
    sql_lines.append("    source_table STRING COMMENT 'Source table name',")
    sql_lines.append("    dax_expression STRING COMMENT 'Original DAX expression',")
    sql_lines.append("    sql_expression STRING COMMENT 'Translated SQL expression',")
    sql_lines.append("    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP()")
    sql_lines.append(") COMMENT 'Power BI measure definitions with SQL translations';")
    sql_lines.append("")

    if referenced_measures:
        sql_lines.append(stmt("INSERT INTO {table}", table=table))
        sql_lines.append("(measure_name, source_table, dax_expression, sql_expression)")
        sql_lines.append("VALUES")
        inserts = []
        for ref_m in referenced_measures:
            sql_expr = translate(
                optional_text(ref_m.get("expression")),
                optional_text(ref_m.get("table")),
            )
            inserts.append(
                values_row(
                    sql_literal(ref_m["name"]),
                    sql_literal(ref_m.get("table", "")),
                    one_line_literal(ref_m.get("expression") or ""),
                    # No DAX means no translation: a NULL, not the text 'NULL'.
                    sql_literal(sql_expr) if ref_m.get("expression") else "NULL",
                )
            )
        sql_lines.append(",\n".join(inserts) + ";")
        sql_lines.append("")


def _summary(
    sql_lines: List[str],
    field_parameters: Sequence[object],
    calculation_groups: Sequence[object],
    referenced_measures: Sequence[object],
    target: Target,
) -> None:
    sql_lines.append("")
    sql_lines.append("-- ==========================================")
    sql_lines.append("-- SUMMARY")
    sql_lines.append("-- ==========================================")
    sql_lines.append(f"-- Field Parameters: {len(field_parameters)}")
    sql_lines.append(f"-- Calculation Groups: {len(calculation_groups)}")
    sql_lines.append(f"-- Referenced Measures: {len(referenced_measures)}")
    sql_lines.append("--")
    sql_lines.append("-- Objects created:")
    sql_lines.append(
        comment(
            "--   TABLE: {obj}  (metadata)",
            obj=target.object("_config_field_parameters"),
        )
    )
    sql_lines.append(
        comment(
            "--   TABLE: {obj} (metadata)",
            obj=target.object("_config_calculation_groups"),
        )
    )
    sql_lines.append(
        comment(
            "--   TABLE: {obj}           (metadata)",
            obj=target.object("_config_measures"),
        )
    )
    for view, note in (
        ("v_kpi_base", "                 (base KPI values)"),
        ("v_kpi_with_dates", "           (KPIs with date dims)"),
        ("v_kpi_ytd", "                  (Year-to-Date)"),
        ("v_kpi_mtd", "                  (Month-to-Date)"),
        ("v_kpi_py", "                   (Prior Year)"),
        ("v_kpi_all_periods", "          (Combined view)"),
        ("v_kpi_yoy", "                  (YoY comparison)"),
    ):
        sql_lines.append(comment("--   VIEW:  {obj}" + note, obj=target.object(view)))
    sql_lines.append("--")
    sql_lines.append(
        "-- IMPORTANT: Before running, update 'date_column' references to your actual date column!"
    )
    sql_lines.append("--")
    sql_lines.append("-- Quick Start:")
    sql_lines.append("--   1. Run this SQL to create all objects")
    sql_lines.append(
        comment(
            "--   2. SELECT * FROM {view};",
            view=target.object("v_kpi_all_periods"),
        )
    )
    sql_lines.append(
        comment("--   3. SELECT * FROM {view};", view=target.object("v_kpi_yoy"))
    )
