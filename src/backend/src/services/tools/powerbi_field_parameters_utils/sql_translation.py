"""DAX to SQL translation for calculation items and measures.

``translate_dax_to_sql`` applies an ordered table of regex rules, then the
bracket-aware DIVIDE rewrite. ``calc_item_sql_pattern`` names the SQL pattern
template a calculation item (CURRENT, YTD, MTD, PY, YoY) maps to.
"""

import re
from typing import Optional, Tuple

from src.services.tools.powerbi_field_parameters_utils.dax_divide import (
    rewrite_divide_calls,
)

# Ordered (pattern, replacement) rules, applied case-insensitively in sequence.
# Patterns match ``table[column]`` (the table name is optional in quotes) or a
# bare ``table`` for COUNTROWS. ``\b`` keeps COUNT from matching inside
# DISTINCTCOUNT.
_SIMPLE_DAX_RULES: Tuple[Tuple[str, str], ...] = (
    # SUM(table[column]) -> SUM(column)
    (r"\bSUM\s*\(\s*'?(\w+)'?\s*\[(\w+)\]\s*\)", r"SUM(\2)"),
    # AVERAGE(table[column]) -> AVG(column)
    (r"\bAVERAGE\s*\(\s*'?(\w+)'?\s*\[(\w+)\]\s*\)", r"AVG(\2)"),
    # COUNT(table[column]) -> COUNT(column)
    (r"\bCOUNT\s*\(\s*'?(\w+)'?\s*\[(\w+)\]\s*\)", r"COUNT(\2)"),
    # COUNTROWS(table) -> COUNT(*)
    (r"\bCOUNTROWS\s*\(\s*'?(\w+)'?\s*\)", r"COUNT(*)"),
    # DISTINCTCOUNT(table[column]) -> COUNT(DISTINCT column)
    (r"\bDISTINCTCOUNT\s*\(\s*'?(\w+)'?\s*\[(\w+)\]\s*\)", r"COUNT(DISTINCT \2)"),
    # MIN(table[column]) -> MIN(column)
    (r"\bMIN\s*\(\s*'?(\w+)'?\s*\[(\w+)\]\s*\)", r"MIN(\2)"),
    # MAX(table[column]) -> MAX(column)
    (r"\bMAX\s*\(\s*'?(\w+)'?\s*\[(\w+)\]\s*\)", r"MAX(\2)"),
)


def translate_dax_to_sql(dax_expression: Optional[str]) -> str:
    """Simple DAX to SQL translation for common patterns."""
    if not dax_expression:
        return "NULL"

    sql = dax_expression.strip()
    for pattern, replacement in _SIMPLE_DAX_RULES:
        sql = re.sub(pattern, replacement, sql, flags=re.IGNORECASE)
    # DIVIDE(a, b) -> a / NULLIF(b, 0)
    sql = rewrite_divide_calls(sql)

    # Returned as SQL: the KPI views use it as an expression, and the measure
    # table escapes it once when it writes the row (sql_literal). Escaping here
    # as well doubled every quote in both places.
    return sql


def calc_item_sql_pattern(item_name: str) -> str:
    """Get SQL pattern template for a calculation item."""
    name_upper = item_name.upper()
    if name_upper == "CURRENT":
        return "{measure}"
    elif "YTD" in name_upper:
        return "SUM({measure}) WHERE date >= DATE_TRUNC(year)"
    elif "MTD" in name_upper:
        return "SUM({measure}) WHERE date >= DATE_TRUNC(month)"
    elif name_upper in ("PY", "PRIOR YEAR", "LY"):
        return "SUM({measure}) WHERE year = year - 1"
    elif "YOY" in name_upper:
        return "(current - prior) / NULLIF(prior, 0)"
    return "{measure}"
