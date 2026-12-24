"""KPI views of the field-parameter SQL export (sections 3 to 7).

Each view is a UNION ALL over the KPI items that have a translated measure. The
measure's SQL comes from the translator; the label and the source table come from
the semantic model, so they enter the text escaped or as a composed name.
"""

from __future__ import annotations

from typing import Callable, List, Optional, Sequence

from src.services.tools.powerbi_sql_text import (
    Row,
    Target,
    comment,
    items_of,
    optional_text,
    sql_literal,
    stmt,
)
from src.utils.sql_compose import SQL

Translate = Callable[[Optional[str], Optional[str]], str]

_BASE_PART = """SELECT
    {label} AS kpi_name,
    {expr} AS kpi_value
FROM {table}"""

_DATED_PART = """SELECT
    {label} AS kpi_name,
    {expr} AS kpi_value,
    -- Update these date expressions to match your actual date column
    DATE_TRUNC('day', CURRENT_DATE()) AS report_date,
    YEAR(CURRENT_DATE()) AS report_year,
    MONTH(CURRENT_DATE()) AS report_month
FROM {table}"""

_YTD_PART = """SELECT
    {label} AS kpi_name,
    'YTD' AS time_period,
    {expr} AS kpi_value
FROM {table}
WHERE date_column >= DATE_TRUNC('year', CURRENT_DATE())
  AND date_column <= CURRENT_DATE()"""

_MTD_PART = """SELECT
    {label} AS kpi_name,
    'MTD' AS time_period,
    {expr} AS kpi_value
FROM {table}
WHERE date_column >= DATE_TRUNC('month', CURRENT_DATE())
  AND date_column <= CURRENT_DATE()"""

_PY_PART = """SELECT
    {label} AS kpi_name,
    'PY' AS time_period,
    {expr} AS kpi_value
FROM {table}
WHERE date_column >= DATEADD(year, -1, DATE_TRUNC('year', CURRENT_DATE()))
  AND date_column <= DATEADD(year, -1, CURRENT_DATE())"""


def _measure_for(item: Row, referenced_measures: Sequence[Row]) -> Optional[Row]:
    return next(
        (m for m in referenced_measures if m["name"] == item["source_measure"]),
        None,
    )


def _union_parts(
    field_parameter: Row,
    referenced_measures: Sequence[Row],
    translate: Translate,
    target: Target,
    template: str,
) -> List[str]:
    """One SELECT per item whose measure has an expression, in item order."""
    parts: List[str] = []
    for item in items_of(field_parameter):
        measure = _measure_for(item, referenced_measures)
        if measure and measure.get("expression"):
            sql_expr = translate(
                optional_text(measure["expression"]),
                optional_text(measure.get("table")),
            )
            parts.append(
                stmt(
                    template,
                    label=SQL(sql_literal(item["label"])),
                    expr=SQL(sql_expr),
                    table=target.object(str(item["source_table"])),
                )
            )
    return parts


def _append_union(sql_lines: List[str], parts: List[str]) -> None:
    if parts:
        sql_lines.append("\nUNION ALL\n".join(parts) + ";")
    sql_lines.append("")


def _base_view(
    sql_lines: List[str],
    field_parameter: Row,
    referenced_measures: Sequence[Row],
    translate: Translate,
    target: Target,
) -> None:
    sql_lines.append(
        stmt("CREATE OR REPLACE VIEW {view} AS", view=target.object("v_kpi_base"))
    )
    parts = _union_parts(
        field_parameter, referenced_measures, translate, target, _BASE_PART
    )
    _append_union(sql_lines, parts)
    sql_lines.append("-- Usage examples:")
    sql_lines.append(
        comment("-- SELECT * FROM {view};", view=target.object("v_kpi_base"))
    )
    sql_lines.append(
        comment(
            "-- SELECT * FROM {view} WHERE kpi_name = 'Confirmed PHC';",
            view=target.object("v_kpi_base"),
        )
    )
    sql_lines.append("")


def _section_3(
    sql_lines: List[str],
    field_parameters: Sequence[Row],
    referenced_measures: Sequence[Row],
    translate: Translate,
    target: Target,
) -> None:
    sql_lines.append("")
    sql_lines.append("-- ==========================================")
    sql_lines.append("-- SECTION 3: WORKING KPI BASE VIEW")
    sql_lines.append("-- ==========================================")
    sql_lines.append("-- This view queries actual source tables and UNIONs results")
    sql_lines.append("-- Each KPI is aggregated from its source table")
    sql_lines.append(
        "-- NOTE: Assumes source tables exist in the target catalog/schema"
    )
    sql_lines.append(
        "--       Adjust table references if they are in different locations"
    )
    sql_lines.append("")
    if field_parameters and referenced_measures:
        _base_view(
            sql_lines, field_parameters[0], referenced_measures, translate, target
        )


def _section_4(
    sql_lines: List[str],
    field_parameters: Sequence[Row],
    referenced_measures: Sequence[Row],
    translate: Translate,
    target: Target,
) -> None:
    sql_lines.append("")
    sql_lines.append("-- ==========================================")
    sql_lines.append("-- SECTION 4: KPI VIEW WITH TIME DIMENSIONS")
    sql_lines.append("-- ==========================================")
    sql_lines.append("-- This view adds date grouping for time intelligence")
    sql_lines.append(
        "-- IMPORTANT: Update 'date_column' to match your actual date column name"
    )
    sql_lines.append("")
    if field_parameters and referenced_measures:
        sql_lines.append(
            stmt(
                "CREATE OR REPLACE VIEW {view} AS",
                view=target.object("v_kpi_with_dates"),
            )
        )
        parts = _union_parts(
            field_parameters[0], referenced_measures, translate, target, _DATED_PART
        )
        _append_union(sql_lines, parts)


def _period_view(
    sql_lines: List[str],
    field_parameter: Row,
    referenced_measures: Sequence[Row],
    translate: Translate,
    target: Target,
    *,
    title: str,
    view: str,
    template: str,
) -> None:
    sql_lines.append(title)
    sql_lines.append(stmt("CREATE OR REPLACE VIEW {view} AS", view=target.object(view)))
    parts = _union_parts(
        field_parameter, referenced_measures, translate, target, template
    )
    _append_union(sql_lines, parts)


def _section_5(
    sql_lines: List[str],
    field_parameters: Sequence[Row],
    referenced_measures: Sequence[Row],
    calculation_groups: Sequence[object],
    translate: Translate,
    target: Target,
) -> None:
    sql_lines.append("")
    sql_lines.append("-- ==========================================")
    sql_lines.append("-- SECTION 5: TIME INTELLIGENCE VIEWS")
    sql_lines.append("-- ==========================================")
    sql_lines.append("-- These views apply standard time intelligence patterns")
    sql_lines.append(
        "-- IMPORTANT: Assumes your source tables have a 'date_column' column"
    )
    sql_lines.append(
        "--            Replace 'date_column' with your actual date column name"
    )
    sql_lines.append("")
    if field_parameters and referenced_measures and calculation_groups:
        fp = field_parameters[0]
        for title, view, template in (
            ("-- YTD (Year-to-Date) View", "v_kpi_ytd", _YTD_PART),
            ("-- MTD (Month-to-Date) View", "v_kpi_mtd", _MTD_PART),
            ("-- PY (Prior Year) View", "v_kpi_py", _PY_PART),
        ):
            _period_view(
                sql_lines,
                fp,
                referenced_measures,
                translate,
                target,
                title=title,
                view=view,
                template=template,
            )


def _section_6(
    sql_lines: List[str],
    field_parameters: Sequence[Row],
    referenced_measures: Sequence[Row],
    target: Target,
) -> None:
    sql_lines.append("")
    sql_lines.append("-- ==========================================")
    sql_lines.append("-- SECTION 6: COMBINED TIME INTELLIGENCE VIEW")
    sql_lines.append("-- ==========================================")
    sql_lines.append("-- Master view combining all time periods for easy querying")
    sql_lines.append(
        "-- Query: SELECT * FROM v_kpi_all_periods WHERE kpi_name = 'X' AND time_period = 'YTD'"
    )
    sql_lines.append("")
    if field_parameters and referenced_measures:
        _all_periods_view(sql_lines, target)


def _all_periods_view(sql_lines: List[str], target: Target) -> None:
    sql_lines.append(
        stmt(
            "CREATE OR REPLACE VIEW {view} AS",
            view=target.object("v_kpi_all_periods"),
        )
    )
    sql_lines.append(
        stmt(
            "SELECT kpi_name, 'Current' AS time_period, kpi_value FROM {view}",
            view=target.object("v_kpi_base"),
        )
    )
    sql_lines.append("UNION ALL")
    for period_view in ("v_kpi_ytd", "v_kpi_mtd"):
        sql_lines.append(
            stmt(
                "SELECT kpi_name, time_period, kpi_value FROM {view}",
                view=target.object(period_view),
            )
        )
        sql_lines.append("UNION ALL")
    sql_lines.append(
        stmt(
            "SELECT kpi_name, time_period, kpi_value FROM {view};",
            view=target.object("v_kpi_py"),
        )
    )
    sql_lines.append("")
    all_periods = target.object("v_kpi_all_periods")
    sql_lines.append("-- Usage examples:")
    sql_lines.append("-- Get all KPIs with all time periods:")
    sql_lines.append(comment("--   SELECT * FROM {view};", view=all_periods))
    sql_lines.append("")
    sql_lines.append("-- Get specific KPI across time periods:")
    sql_lines.append(
        comment(
            "--   SELECT * FROM {view} WHERE kpi_name = 'Confirmed PHC';",
            view=all_periods,
        )
    )
    sql_lines.append("")
    sql_lines.append("-- Compare Current vs YTD for all KPIs:")
    sql_lines.append(
        comment(
            "--   SELECT * FROM {view} WHERE time_period IN ('Current', 'YTD');",
            view=all_periods,
        )
    )
    sql_lines.append("")


_YOY_SELECT = [
    "SELECT",
    "    c.kpi_name,",
    "    c.kpi_value AS current_value,",
    "    p.kpi_value AS prior_year_value,",
    "    c.kpi_value - p.kpi_value AS yoy_change,",
    "    CASE WHEN p.kpi_value != 0",
    "         THEN ROUND((c.kpi_value - p.kpi_value) / p.kpi_value * 100, 2)",
    "         ELSE NULL",
    "    END AS yoy_pct_change",
]


def _section_7(
    sql_lines: List[str],
    field_parameters: Sequence[Row],
    referenced_measures: Sequence[Row],
    target: Target,
) -> None:
    sql_lines.append("")
    sql_lines.append("-- ==========================================")
    sql_lines.append("-- SECTION 7: YEAR-OVER-YEAR COMPARISON VIEW")
    sql_lines.append("-- ==========================================")
    sql_lines.append("-- Calculates YoY % change by comparing Current to Prior Year")
    sql_lines.append("")
    if field_parameters and referenced_measures:
        _yoy_view(sql_lines, target)


def _yoy_view(sql_lines: List[str], target: Target) -> None:
    sql_lines.append(
        stmt("CREATE OR REPLACE VIEW {view} AS", view=target.object("v_kpi_yoy"))
    )
    sql_lines.extend(_YOY_SELECT)
    sql_lines.append(
        stmt(
            "FROM {base} c",
            base=target.object("v_kpi_base"),
        )
    )
    sql_lines.append(
        stmt(
            "LEFT JOIN {py} p ON c.kpi_name = p.kpi_name;",
            py=target.object("v_kpi_py"),
        )
    )
    sql_lines.append("")
    yoy = target.object("v_kpi_yoy")
    sql_lines.append("-- Usage:")
    sql_lines.append(comment("--   SELECT * FROM {view};", view=yoy))
    sql_lines.append(
        comment(
            "--   SELECT * FROM {view} WHERE yoy_pct_change > 10;"
            "  -- KPIs up more than 10%",
            view=yoy,
        )
    )
    sql_lines.append("")


def kpi_view_lines(
    sql_lines: List[str],
    field_parameters: Sequence[Row],
    calculation_groups: Sequence[object],
    referenced_measures: Sequence[Row],
    translate: Translate,
    target: Target,
) -> None:
    """Append sections 3 to 7 (the KPI views) to ``sql_lines``."""
    _section_3(sql_lines, field_parameters, referenced_measures, translate, target)
    _section_4(sql_lines, field_parameters, referenced_measures, translate, target)
    _section_5(
        sql_lines,
        field_parameters,
        referenced_measures,
        calculation_groups,
        translate,
        target,
    )
    _section_6(sql_lines, field_parameters, referenced_measures, target)
    _section_7(sql_lines, field_parameters, referenced_measures, target)
