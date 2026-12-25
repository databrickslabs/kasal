"""Read the structure of one table's transpiled SQL (``MQueryParser._parse_sql``).

Pure functions over the SQL text, one per part of the structure: the source table,
the joined dimension tables, the aggregate columns, the GROUP BY dimensions, the
WHERE conditions that can be lifted to the view, and the calculated columns.
"""

from __future__ import annotations

import re

from .constants import (
    RE_AGG_COL,
    RE_CALC_COL,
    RE_CASE_AGG,
    RE_COALESCE_AGG,
    RE_FROM_CLAUSE,
    RE_GROUP_BY,
    RE_LEFT_JOIN,
)
from .m_text_literal import decode_m_escapes

_VALID_IDENT = re.compile(r"^[a-zA-Z_]\w*$")
_WHERE_CLAUSE = re.compile(
    r"\bWHERE\b\s+(.*?)(?:\bGROUP\s+BY\b|\bORDER\s+BY\b|\bHAVING\b|$)",
    re.IGNORECASE | re.DOTALL,
)
# A WHERE condition that reads a report/query parameter (``:p``, ``${p}``) is not a
# constant of the view.
_PARAMETER_REF = re.compile(r"[:$]\{?\w+\}?")
_COMPARISON = re.compile(r"[a-zA-Z_]\w*\s*[=<>!]")
_SHORT_ALIAS_REF = re.compile(r"\b[a-z]\d*\.(\w+)")


def normalize_m_escapes(sql: str) -> str:
    """The SQL with Power Query M escape tokens decoded, so none leaks into a name.

    Covers the ``#(...)`` character escapes (``m_text_literal``) and doubled-quote
    literals (``"" .. ""``), which become single-quoted SQL strings."""
    sql = decode_m_escapes(sql)
    return re.sub(r'""([^"]*)""', r"'\1'", sql)


def is_cte_query(sql: str) -> bool:
    """A ``CREATE ... WITH`` statement: its main query follows the CTEs."""
    return sql.strip().upper().startswith("CREATE") and "WITH " in sql.upper()


def final_select(sql: str) -> str:
    """For CTE queries, the SQL from the first top-level SELECT after the CTEs."""
    lines = sql.split("\n")
    first_select_idx = -1
    in_paren_depth = 0
    for i, line in enumerate(lines):
        stripped = line.strip()
        in_paren_depth += stripped.count("(") - stripped.count(")")
        if stripped.upper().startswith("SELECT") and in_paren_depth <= 0:
            first_select_idx = i
            break
    if first_select_idx > 0:
        return "\n".join(lines[first_select_idx:])
    return sql


def _first_qualified_from(sql: str) -> str:
    return next(
        (m.group(1) for m in RE_FROM_CLAUSE.finditer(sql) if "." in m.group(1)), ""
    )


def source_table(sql: str, main_sql: str) -> str:
    """The first qualified FROM target of the main query, else of the whole SQL."""
    return _first_qualified_from(main_sql) or _first_qualified_from(sql)


def join_sources(sql: str) -> dict[str, str]:
    """``{alias: qualified table}`` of the LEFT JOINs reading a qualified table."""
    joined: dict[str, str] = {}
    for m in RE_LEFT_JOIN.finditer(sql):
        if "." in m.group(1):
            joined[m.group(2)] = m.group(1)
    return joined


def sql_aliases(sql: str, joined: dict[str, str]) -> set[str]:
    """Every table alias of the SQL (the joins, FROM and JOIN ... ON targets)."""
    aliases: set[str] = set(joined.keys())
    for m_from in re.finditer(r"\bFROM\s+[\w.]+\s+(?:AS\s+)?(\w+)", sql, re.IGNORECASE):
        aliases.add(m_from.group(1))
    for m_join in re.finditer(
        r"\bJOIN\s+[\w.]+\s+(?:AS\s+)?(\w+)\s+ON\b", sql, re.IGNORECASE
    ):
        aliases.add(m_join.group(1))
    return aliases


def aggregate_scan_sql(sql: str, main_sql: str, is_cte: bool) -> str:
    """Where the aggregates are read: the main query, or the whole SQL of a CTE query
    whose main query aggregates nothing itself."""
    if is_cte and not RE_AGG_COL.search(main_sql):
        return sql
    return main_sql


def aggregate_columns(scan_sql: str) -> list[dict]:
    """The aggregate columns, first occurrence of each alias kept: plain ``SUM``s, then
    ``COALESCE(SUM(a), 0) - COALESCE(SUM(b), 0)`` differences, then CASE aggregates."""
    columns: list[dict] = []
    seen: set[str] = set()

    def add(alias: str, column: dict) -> None:
        if alias not in seen:
            columns.append(column)
            seen.add(alias)

    for m in RE_AGG_COL.finditer(scan_sql):
        add(m.group(2), {"name": m.group(2), "source_col": m.group(1)})
    for m in RE_COALESCE_AGG.finditer(scan_sql):
        alias = m.group(3)
        expr = (
            f"COALESCE(SUM(source.{m.group(1)}), 0) - "
            f"COALESCE(SUM(source.{m.group(2)}), 0)"
        )
        add(alias, {"name": alias, "source_col": alias, "expr": expr})
    for m in RE_CASE_AGG.finditer(scan_sql):
        alias = m.group(1)
        expr = m.group(0).rsplit(" AS ", 1)[0].strip()
        add(alias, {"name": alias, "source_col": alias, "expr": expr})
    return columns


def split_select_columns(text: str) -> list[str]:
    """Split a SELECT column list on commas, respecting parentheses."""
    parts = []
    depth = 0
    current: list[str] = []
    for ch in text:
        if ch == "," and depth == 0:
            parts.append("".join(current))
            current = []
            continue
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        current.append(ch)
    if current:
        parts.append("".join(current))
    return parts


def _is_aggregate_expr(expr: str) -> bool:
    return bool(
        re.match(r"(?:sum|count|avg|min|max)\s*\(", expr, re.IGNORECASE)
        or "COALESCE(SUM" in expr.upper()
        or "-- Calculated" in expr
    )


def _output_name(expr: str) -> str:
    as_match = re.search(r"\bAS\s+`?(\w+)`?\s*$", expr, re.IGNORECASE)
    if as_match:
        return as_match.group(1)
    return expr.split(".")[-1].strip().rstrip(",")


def infer_group_by_all(sql: str, agg_names: set[str]) -> list[str]:
    """For GROUP BY ALL, the dimensions: the SELECT columns that are not aggregates."""
    union_match = re.search(r"\bUNION\s+(?:ALL\s+)?SELECT\b", sql, re.IGNORECASE)
    if union_match:
        sql = sql[: union_match.start()]
    select_match = re.search(r"SELECT\s+([\s\S]+?)\s+FROM\s+", sql, re.IGNORECASE)
    if not select_match:
        return []
    cols: list[str] = []
    for raw in split_select_columns(select_match.group(1)):
        expr = raw.strip()
        if not expr or _is_aggregate_expr(expr):
            continue
        name = _output_name(expr)
        if name and name not in agg_names and re.match(r"^[a-zA-Z_]\w*$", name):
            cols.append(name)
    return cols


def group_by_columns(main_sql: str, agg_names: set[str]) -> list[str]:
    """The GROUP BY columns, unqualified (inferred from the SELECT for GROUP BY ALL)."""
    gb_match = RE_GROUP_BY.search(main_sql)
    if not gb_match:
        return []
    gb_text = gb_match.group(1).strip()
    if gb_text.upper() == "ALL":
        return infer_group_by_all(main_sql, agg_names)
    group_cols = []
    for raw in gb_text.split(","):
        col = raw.strip().rstrip(",")
        if col:
            group_cols.append(col.split(".")[-1] if "." in col else col)
    return group_cols


def clean_group_columns(group_cols: list[str]) -> list[str]:
    """Valid identifiers, first occurrence only, without a ``<name><digit>`` duplicate
    of another column (``code2`` beside ``code``)."""
    clean_cols: list[str] = []
    for c in group_cols:
        if _VALID_IDENT.match(c) and c not in clean_cols:
            clean_cols.append(c)
    base_names = set(clean_cols)
    filtered = []
    for c in clean_cols:
        m_suffix = re.match(r"^(.+?)(\d)$", c)
        if m_suffix and m_suffix.group(1) in base_names:
            continue
        filtered.append(c)
    return filtered


def split_where_conditions(where_text: str) -> list[str]:
    """Split a WHERE clause on top-level AND, respecting parentheses."""
    conditions: list[str] = []
    depth = 0
    current: list[str] = []
    for token in re.split(r"\b(AND)\b", where_text, flags=re.IGNORECASE):
        if token.upper() == "AND" and depth == 0:
            conditions.append(" ".join(current).strip())
            current = []
        else:
            depth += token.count("(") - token.count(")")
            current.append(token)
    if current:
        conditions.append(" ".join(current).strip())
    return conditions


def _unbalanced_case(cond: str) -> bool:
    """A CASE cut by the AND split: more CASE than END keywords."""
    if not re.search(r"\bCASE\b", cond, re.IGNORECASE):
        return False
    case_count = len(re.findall(r"\bCASE\b", cond, re.IGNORECASE))
    end_count = len(re.findall(r"\bEND\b", cond, re.IGNORECASE))
    return case_count > end_count


def _is_liftable(cond: str) -> bool:
    """Whether a WHERE condition is a whole, constant comparison the view can keep."""
    if not cond or _PARAMETER_REF.search(cond) or _unbalanced_case(cond):
        return False
    if cond.count("'") % 2 != 0:  # a literal cut by the AND split
        return False
    return bool(_COMPARISON.search(cond)) or "IN" in cond.upper()


def static_filters(main_sql: str, aliases: set[str]) -> list[str]:
    """The main query's WHERE conditions that are constant, read through ``source.``."""
    where_match = _WHERE_CLAUSE.search(main_sql)
    if not where_match:
        return []
    filters: list[str] = []
    for raw in split_where_conditions(where_match.group(1).strip()):
        cond = raw.strip()
        if not _is_liftable(cond):
            continue
        for alias in aliases:
            cond = re.sub(rf"\b{re.escape(alias)}\.(\w+)", r"source.\1", cond)
        filters.append(_SHORT_ALIAS_REF.sub(r"source.\1", cond))
    return filters


def calculated_columns(sql: str) -> list[dict]:
    """``[{name, expr}]`` of the ``-- Calculated Columns`` section, up to FROM/WHERE."""
    calc_cols: list[dict] = []
    in_calc_section = False
    for line in sql.split("\n"):
        if "-- Calculated Columns" in line:
            in_calc_section = True
            continue
        if not in_calc_section:
            continue
        cm = RE_CALC_COL.match(line)
        if cm:
            calc_cols.append(
                {"name": cm.group(2), "expr": cm.group(1).strip().rstrip(",")}
            )
        elif line.strip().startswith("FROM") or line.strip().startswith("WHERE"):
            in_calc_section = False
    return calc_cols
