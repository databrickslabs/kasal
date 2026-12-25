"""DAX filtered-SUMX patterns: ``CALCULATE(SUMX(FILTER(T, <cond>), T[col]))`` and kin.

Mixed into ``DaxTranslator``. Each part of the measure — one ``SUMX`` over a ``FILTER``,
optionally assigned to a ``var`` — becomes ``SUM(<alias>.<col>) FILTER (WHERE ...)``. The
FILTER condition is translated in full or the measure is a gap: never the same sum with a
filter missing.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

from .dax_condition_sql import _sql_in_list
from .dax_filtered_iterator_sums import translate_filtered_iterator_sum
from .dax_var_chain import divide_alternate
from .dax_whole_call import filtered_iterator
from .join_detector import _sanitize_alias
from .sql_division import divide_or_reason

_RETURN_EXPR = re.compile(r"return\s+(.+?)(?:\s*//.*)?$", re.IGNORECASE | re.DOTALL)


def _sumx_return_expr(cleaned: str, parts: list[dict]) -> str | None:
    """The ``return`` expression of a var chain; the one var's name when there is none."""
    ret_match = _RETURN_EXPR.search(cleaned)
    if ret_match:
        return ret_match.group(1).strip()
    return parts[0]["var"] if len(parts) == 1 else None


class DaxSumxFilterMixin:
    # Members of the host (DaxTranslator) these patterns use; declared for type checks.
    filter_sets: dict
    _cwc_filter_column: str
    _fact_join_map_cfg: dict[str, dict]
    _fact_joins: list[dict]
    _source_col_map: dict[str, str]

    if TYPE_CHECKING:

        @staticmethod
        def _strip_var_block(dax: str) -> str: ...

        @staticmethod
        def _strip_return(text: str) -> str: ...

        @staticmethod
        def _extract_divide_args(text: str) -> tuple[str, str] | None: ...

        def _resolve_remaining_dax(self, sql: str) -> str: ...

        def _dim_table_to_alias(self, dim_table: str) -> str: ...

        def _resolve_filter_alias(
            self, dax_table: str, dax_col: str
        ) -> tuple[str, str]: ...

        def _dax_condition_to_sql(self, condition: str, table_key: str) -> str: ...

        def _dax_condition_to_sql_cross_table(
            self, condition: str, filter_table: str
        ) -> str: ...

        def _dax_condition_to_sql_qualified(
            self, condition: str, filter_table: str, table_key: str
        ) -> str: ...

    # ── Match functions ──────────────────────────────────────────────────

    def _match_calc_sumx_vars_divide(self, dax: str, name: str) -> dict | None:
        cleaned = self._strip_var_block(dax)
        cleaned = self._strip_return(cleaned)
        ret_match = re.search(r"(?:return\s+)?DIVIDE\s*\(", cleaned, re.IGNORECASE)
        if not ret_match:
            return None
        parts = self._extract_calc_sumx_assignments(cleaned)
        if not parts:
            return None
        divide_text = cleaned[ret_match.start() :]
        divide_text = re.sub(
            r"^return\s+", "", divide_text, flags=re.IGNORECASE
        ).strip()
        return {"parts": parts, "divide_text": divide_text}

    def _match_calculate_sumx_filter_inner(self, dax: str, name: str) -> dict | None:
        cleaned = self._strip_var_block(dax)
        cleaned = self._strip_return(cleaned)
        if "DIVIDE(" in cleaned.upper():
            return None
        parts = self._extract_calc_sumx_assignments(cleaned)
        if not parts:
            m = re.search(
                r"CALCULATE\s*\(\s*SUMX\s*\(\s*FILTER\s*\(\s*(\w+)\s*,\s*(.*?)\s*\)\s*,\s*(\w+)\[(\w+)\]\s*\)\s*\)",
                cleaned,
                re.IGNORECASE | re.DOTALL,
            )
            if not m:
                return None
            parts = [
                {
                    "var": None,
                    "table": m.group(1),
                    "column": m.group(4),
                    "condition": m.group(2),
                    "filter_table": m.group(1),
                }
            ]
        return {"parts": parts, "return_expr": _sumx_return_expr(cleaned, parts)}

    def _match_calculate_sumx_filter_outer(self, dax: str, name: str) -> dict | None:
        cleaned = self._strip_var_block(dax)
        cleaned = self._strip_return(cleaned)
        if "DIVIDE(" in cleaned.upper():
            return None
        parts = self._extract_calc_sumx_assignments(cleaned)
        if not parts:
            return None
        return {"parts": parts, "return_expr": _sumx_return_expr(cleaned, parts)}

    def _match_sumx_filter(self, dax: str, name: str) -> dict | None:
        part = filtered_iterator(self._strip_return(self._strip_var_block(dax)), "SUMX")
        if part is None:
            return None
        return {"parts": [{"var": None, **part}], "return_expr": None}

    # ── Translate functions ──────────────────────────────────────────────

    def _translate_filtered_iterator_sum(
        self, match: dict, dax: str, table_key: str
    ) -> tuple[str | None, str]:
        """Each term by the single filtered-SUMX rule, combined as DAX adds."""
        return translate_filtered_iterator_sum(
            match,
            lambda part: self._translate_sumx_parts(
                {"parts": [{"var": None, **part}], "return_expr": None}, dax, table_key
            ),
        )

    def _translate_sumx_parts(
        self, match: dict, dax: str, table_key: str
    ) -> tuple[str | None, str]:
        parts = match["parts"]
        return_expr = match.get("return_expr")
        if len(parts) == 1 and (
            return_expr is None
            or return_expr == parts[0]["var"]
            or parts[0]["var"] is None
        ):
            return self._part_sum_sql(parts[0], table_key, dax)
        var_map = {}
        for p in parts:
            var_name = p["var"]
            if var_name is None:
                continue
            sql, reason = self._part_sum_sql(p, table_key, dax)
            if sql is None:
                return None, reason
            var_map[var_name] = sql
        if return_expr and var_map:
            sql = return_expr
            for var_name in sorted(var_map.keys(), key=len, reverse=True):
                sql = re.sub(
                    rf"\b{re.escape(var_name)}\b", f"({var_map[var_name]})", sql
                )
            return sql.strip(), ""
        return None, "Complex multi-part SUMX expression"

    def _translate_calc_sumx_vars_divide(
        self, match: dict, dax: str, table_key: str
    ) -> tuple[str | None, str]:
        parts = match["parts"]
        divide_text = match["divide_text"]
        var_map: dict[str, str] = {}
        for p in parts:
            sql, reason = self._vars_divide_part_sql(p, table_key, dax)
            if sql is None:
                return None, reason
            var_map[p["var"]] = sql
        inner = self._extract_divide_args(divide_text)
        if inner is None:
            return None, "Could not parse DIVIDE arguments"
        num_expr, den_expr = inner
        num_sql = self._substitute_vars(num_expr.strip(), var_map)
        den_sql = self._substitute_vars(den_expr.strip(), var_map)
        if num_sql and den_sql:
            final, reason = divide_or_reason(
                num_sql, den_sql, divide_alternate(divide_text)
            )
            return (self._resolve_remaining_dax(final), "") if final else (None, reason)
        return None, "DIVIDE references variables not found"

    # ── Helpers ──────────────────────────────────────────────────────────

    def _part_filters(
        self, part: dict, table_key: str, dax: str
    ) -> tuple[list[str] | None, str]:
        """The FILTER clause of a SUMX part as a list, or ``(None, reason)`` when the DAX
        has a filter condition that could not be translated."""
        filter_sql = self._build_filter_clause(part, table_key, dax)
        if filter_sql:
            return [filter_sql], ""
        if part.get("condition"):
            return None, f"Untranslatable FILTER condition: {part['condition']}"
        return [], ""

    def _sum_with_filters(
        self, alias: str, physical_col: str, filter_parts: list[str]
    ) -> str:
        """``SUM(<alias>.<col>)`` with the filters and the alias's implicit filters."""
        self._extend_with_implicit_filters(filter_parts, alias)
        combined = " AND ".join(filter_parts) if filter_parts else None
        if combined:
            return f"SUM({alias}.{physical_col}) FILTER (WHERE {combined})"  # identifiers validated; filters escaped or pipeline-config SQL — nosemgrep: tmp.databricks.sql-injection.fstring-where
        return f"SUM({alias}.{physical_col})"

    def _part_sum_sql(
        self, part: dict, table_key: str, dax: str
    ) -> tuple[str | None, str]:
        """The SQL of one filtered SUMX part, or ``(None, reason)``."""
        alias, col_map = self._resolve_table_alias(part["table"], table_key)
        physical_col = _sanitize_alias(col_map.get(part["column"], part["column"]))
        filter_parts, reason = self._part_filters(part, table_key, dax)
        if filter_parts is None:
            # Filter condition exists in DAX but could not be translated
            return None, reason
        return self._sum_with_filters(alias, physical_col, filter_parts), ""

    def _vars_divide_part_sql(
        self, part: dict, table_key: str, dax: str
    ) -> tuple[str | None, str]:
        """``_part_sum_sql`` with the part's outer ``FILTER`` (the CALCULATE argument)."""
        alias, col_map = self._resolve_table_alias(part["table"], table_key)
        physical_col = _sanitize_alias(col_map.get(part["column"], part["column"]))
        filter_parts, reason = self._part_filters(part, table_key, dax)
        if filter_parts is None:
            return None, reason
        outer_cond = part.get("outer_filter_condition")
        outer_table = part.get("outer_filter_table")
        if outer_cond and outer_table:
            outer_filter = self._build_filter_clause(
                {"condition": outer_cond, "filter_table": outer_table},
                table_key,
                dax,
            )
            if not outer_filter:
                return None, f"Untranslatable outer FILTER condition: {outer_cond}"
            filter_parts.append(outer_filter)
        return self._sum_with_filters(alias, physical_col, filter_parts), ""

    def _extract_calc_sumx_assignments(self, cleaned: str) -> list[dict] | None:
        parts = []
        for m in re.finditer(
            r"(?:var\s+)?(\w+)\s*=\s*CALCULATE\s*\(\s*SUMX\s*\(\s*FILTER\s*\("
            r"\s*(\w+)\s*,\s*(.*?)\s*\)\s*,\s*(\w+)\[(\w+)\]\s*\)"
            r"(?:\s*,\s*FILTER\s*\(\s*(\w+)\s*,\s*(.*?)\s*\)\s*)?\)",
            cleaned,
            re.IGNORECASE | re.DOTALL,
        ):
            part = {
                "var": m.group(1),
                "table": m.group(2),
                "column": m.group(5),
                "condition": m.group(3),
                "filter_table": m.group(2),
            }
            if m.group(6) and m.group(7):
                part["outer_filter_table"] = m.group(6)
                part["outer_filter_condition"] = m.group(7)
            parts.append(part)
        return parts or None

    def _resolve_table_alias(self, table_ref: str, table_key: str) -> tuple[str, dict]:
        """Resolve DAX table reference to SQL alias and column map."""
        if table_ref == table_key or table_ref not in self._fact_join_map_cfg:
            # Same-fact reference → alias 'source', remapping physical column names
            # to the source SELECT's output aliases (e.g. kbi_value → value) so
            # SUM(source.col) references a column the source actually exposes.
            return "source", self._source_col_map
        fj = self._fact_join_map_cfg[table_ref]
        alias = _sanitize_alias(fj.get("alias", table_ref.lower()))
        col_map = fj.get("column_map", {})
        return alias, col_map

    def _build_filter_clause(self, part: dict, table_key: str, dax: str) -> str:
        """Build SQL FILTER clause from a parsed SUMX part.

        Handles variable references, CWC_Filter=1 patterns, cross-table facts,
        qualified dim refs, and generic conditions.
        """
        condition = part.get("condition", "")
        filter_table = part.get("filter_table", "")
        if not condition:
            return ""

        # Variable reference: Table[col] in varName (the WHOLE condition, so no
        # other conjunct is dropped)
        var_ref_match = re.fullmatch(
            r"\s*(\w+)\[(\w+)\]\s+in\s+(\w+)\s*", condition, re.IGNORECASE
        )
        if var_ref_match:
            dim_table = var_ref_match.group(1)
            dim_col = var_ref_match.group(2)
            var_name = var_ref_match.group(3)
            values = self._resolve_var_filter_set(var_name, dax)
            if values:
                alias, phys_col = self._resolve_filter_alias(dim_table, dim_col)
                in_list = _sql_in_list(values)
                return f"{alias}.{phys_col} IN ({in_list})"

        # Check for CWC_Filter=1 pattern (only if CWC_FILTER filter set is configured)
        if self.filter_sets.get("CWC_FILTER"):
            cwc_match = re.fullmatch(
                r"\s*\(?\s*(\w+)\[CWC_Filter\]\s*=\s*1\s*\)?\s*",
                condition,
                re.IGNORECASE,
            )
            if cwc_match:
                dim_table = cwc_match.group(1)
                alias = self._dim_table_to_alias(dim_table)
                cwc_values = self.filter_sets["CWC_FILTER"]
                in_list = _sql_in_list(cwc_values)
                return f"{alias}.{self._cwc_filter_column} IN ({in_list})"

        # Cross-table fact filter
        if filter_table and filter_table in self._fact_join_map_cfg:
            return self._dax_condition_to_sql_cross_table(condition, filter_table)

        # Qualified dim reference (different table than the fact)
        if filter_table and filter_table.lower() != table_key.lower():
            return self._dax_condition_to_sql_qualified(
                condition, filter_table, table_key
            )

        return self._dax_condition_to_sql(condition, table_key)

    def _resolve_var_filter_set(self, var_name: str, dax: str) -> list[str] | None:
        """Resolve a variable reference to a list of filter values."""
        m = re.search(
            rf"var\s+{re.escape(var_name)}\s*=\s*\{{([^}}]+)\}}",
            dax,
            re.IGNORECASE,
        )
        if m:
            vals = re.findall(r'"([^"]*)"', m.group(1))
            if vals:
                return vals
        # Check named filter sets
        for set_name, values in self.filter_sets.items():
            if isinstance(values, list) and var_name.lower() == set_name.lower():
                return values
        return None

    def _extend_with_implicit_filters(self, filter_parts: list, alias: str) -> None:
        """Add MQuery implicit filters for a fact join alias."""
        safe_alias = _sanitize_alias(alias)
        for fj in self._fact_joins:
            if fj.get("name") == safe_alias:
                fj_cfg = fj.get("_fact_join_config", {})
                for impl in fj_cfg.get("implicit_filters", []):
                    impl_sql = impl.format(alias=safe_alias)
                    if impl_sql not in " AND ".join(filter_parts):
                        filter_parts.append(impl_sql)

    @staticmethod
    def _substitute_vars(expr: str, var_map: dict[str, str]) -> str | None:
        """Substitute variable names with their SQL equivalents."""
        result = expr
        for var_name in sorted(var_map.keys(), key=len, reverse=True):
            result = re.sub(rf"\b{re.escape(var_name)}\b", var_map[var_name], result)
        if (
            re.search(r"\b[a-z]\d?\b", result)
            and "source." not in result
            and "SUM(" not in result
        ):
            return None
        return result
