"""DAX aggregate, filter and time patterns, mixed into ``DaxTranslator``.

The deterministic single-pattern families: the display-only rejects, simple
``SUM``/``SUMX``/``AVERAGE``/``COUNT``/``MIN``/``MAX``/``DISTINCTCOUNT``, ``CALCULATE``
with one equality filter or a filtered aggregate, ``COUNTX``/``AVERAGEX`` over a
``FILTER``, ``USERELATIONSHIP``, ``DISTINCTCOUNTNOBLANK``, ``DIVIDE`` and
``SAMEPERIODLASTYEAR``. Each family is a ``_match_*`` (DAX to a match dict or None) and a
``_translate_*`` (match to ``(sql, reason)``) pair that ``DaxTranslator`` registers.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

from . import dax_filtered_aggregates
from .constants import RE_SIMPLE_SUM
from .dax_condition_sql import _sql_str_literal
from .dax_sumx_terms import match_sumx_terms, translate_sumx_terms
from .dax_var_chain import divide_alternate
from .dax_whole_call import FILTER_CALL, filtered_iterator, sumx_of_column
from .sql_division import divide_or_reason


def _display_artifact_reason(dax: str, dax_up: str) -> str | None:
    """Why a measure is a display artifact with nothing to aggregate (a blank guard, a
    placeholder, a filter-state test), or None. ``dax_up`` is ``dax`` upper-cased."""
    if (
        "ISBLANK" in dax_up
        and "BLANK()" in dax_up
        and "SUMX" not in dax_up
        and "SUM(" not in dax_up
    ):
        return "ISBLANK+BLANK guard (no aggregation)"
    if dax.strip() in ("Not available", ""):
        return "DAX expression not available"
    dax_no_comments = "\n".join(
        item_value
        for item_value in dax.split("\n")
        if not item_value.strip().startswith("//")
    )
    if dax_no_comments.strip().upper() in ("BLANK()", "BLANK"):
        return "BLANK() placeholder"
    if re.search(r"\bISFILTERED\s*\(", dax, re.IGNORECASE):
        return "ISFILTERED (PBI-specific)"
    return None


class DaxAggregatePatternMixin:
    if TYPE_CHECKING:
        # Members of the host (DaxTranslator) these patterns use; declared for type checks.

        @staticmethod
        def _strip_var_block(dax: str) -> str: ...

        @staticmethod
        def _strip_return(text: str) -> str: ...

        @staticmethod
        def _extract_divide_args(text: str) -> tuple[str, str] | None: ...

        def translate_expression(self, dax_expr: str, table_key: str) -> str | None: ...

        def _match_format_func(self, dax: str, name: str) -> dict | None: ...

        def _filtered_agg(
            self, agg: str, match: dict, table_key: str
        ) -> tuple[str | None, str]: ...

        def _dax_condition_to_sql(self, condition: str, table_key: str) -> str: ...

    # Pre-compiled regexes for business-logic detection in quick-reject
    _RE_AGG_FUNCS = re.compile(
        r"\b(SUM|SUMX|COUNT|COUNTX|AVERAGE|AVERAGEX|DIVIDE|MIN|MAX)\s*\(",
        re.IGNORECASE,
    )
    _RE_MEASURE_REFS = re.compile(r"(?<!\w)\[[^\]]+\]")  # [MeasureRef] not Table[col]

    def _match_quick_reject(self, dax: str, name: str) -> dict | None:
        dax_up = dax.upper()
        if "FORMAT(" in dax_up:
            # FORMAT is now handled deterministically by the `format_func`
            # converter when its inner expression is translatable (a real
            # Table[column] or aggregate). Only reject as display-only when the
            # converter CAN'T translate it — e.g. FORMAT of a literal, a bare
            # table name, or a pure display function (TODAY()) — so we neither
            # waste an LLM call nor emit meaningless SQL.
            if self._match_format_func(dax, name) is not None:
                return None
            return {"reason": "FORMAT function (display-only)"}
        if "_COLOR" in name.upper() or "COLOR" == name.upper().split("_")[-1]:
            # Check if this "color" measure contains aggregation functions or
            # measure refs that indicate business logic, not just display formatting
            has_aggregation = bool(self._RE_AGG_FUNCS.search(dax))
            has_measure_refs = bool(self._RE_MEASURE_REFS.search(dax))
            if has_aggregation or has_measure_refs:
                # Contains business logic — don't reject, let other patterns try
                return None
            return {"reason": "Color/conditional formatting measure (display-only)"}
        reason = _display_artifact_reason(dax, dax_up)
        if reason:
            return {"reason": reason}
        return self._match_selectedvalue_switch(dax, name)

    def _match_simple_sum(self, dax: str, name: str) -> dict | None:
        cleaned = self._strip_var_block(dax)
        m = RE_SIMPLE_SUM.fullmatch(cleaned.strip())
        if m:
            return {"table": m.group(1), "column": m.group(2)}
        return None

    def _match_simple_sumx(self, dax: str, name: str) -> dict | None:
        # The whole expression must be SUMX(T, T[c]): a search also matched the SUMX inside
        # a VAR block or beside other terms, and the rest was dropped.
        return sumx_of_column(self._strip_return(self._strip_var_block(dax)))

    # Simple single-column aggregations: AVERAGE / COUNT / MIN / MAX /
    # DISTINCTCOUNT / COUNTA, plus COUNTROWS(table). Deterministic, no LLM.
    _SIMPLE_AGG_FUNCS = {
        "AVERAGE": "AVG",
        "COUNT": "COUNT",
        "COUNTA": "COUNT",
        "MIN": "MIN",
        "MAX": "MAX",
        "DISTINCTCOUNT": "COUNT_DISTINCT",
    }

    def _match_simple_agg(self, dax: str, name: str) -> dict | None:
        cleaned = self._strip_return(self._strip_var_block(dax)).strip()
        # COUNTROWS(table) → COUNT(*)
        m = re.fullmatch(
            r"\s*(?:CALCULATE\s*\(\s*)?COUNTROWS\s*\(\s*(\w+)\s*\)\s*\)?\s*",
            cleaned,
            re.IGNORECASE,
        )
        if m:
            return {"func": "COUNTROWS", "column": None}
        # AVERAGE/COUNT/MIN/MAX/DISTINCTCOUNT(table[col])
        m = re.fullmatch(
            r"\s*(?:CALCULATE\s*\(\s*)?"
            r"(AVERAGE|COUNTA|COUNT|DISTINCTCOUNT|MIN|MAX)\s*"
            r"\(\s*(\w+)\[(\w+)\]\s*\)\s*\)?\s*",
            cleaned,
            re.IGNORECASE,
        )
        if m and m.group(1).upper() in self._SIMPLE_AGG_FUNCS:
            return {"func": m.group(1).upper(), "column": m.group(3)}
        return None

    def _translate_simple_agg(
        self, match: dict, dax: str, table_key: str
    ) -> tuple[str | None, str]:
        func = match["func"]
        if func == "COUNTROWS":
            return "COUNT(*)", ""
        spark = self._SIMPLE_AGG_FUNCS.get(func)
        col = match["column"]
        if spark == "COUNT_DISTINCT":
            return f"COUNT(DISTINCT source.{col})", ""
        return f"{spark}(source.{col})", ""

    # CALCULATE(SUM(t[col]), t[dim] = <value>) → conditional aggregation.
    # Single equality filter only; anything more complex falls through to LLM.
    def _match_calculate_equality_filter(self, dax: str, name: str) -> dict | None:
        cleaned = self._strip_return(self._strip_var_block(dax)).strip()
        if "CALCULATE" not in cleaned.upper() or FILTER_CALL.search(cleaned):
            return None
        m = re.fullmatch(
            r"\s*CALCULATE\s*\(\s*"
            r"(SUM|AVERAGE|COUNT|MIN|MAX)\s*\(\s*(\w+)\[(\w+)\]\s*\)\s*,\s*"
            r'(\w+)\[(\w+)\]\s*=\s*("[^"]*"|\'[^\']*\'|-?\d+(?:\.\d+)?|TRUE\s*\(\s*\)|FALSE\s*\(\s*\))'
            r"\s*\)\s*",
            cleaned,
            re.IGNORECASE,
        )
        if not m:
            return None
        return {
            "agg": m.group(1).upper(),
            "agg_col": m.group(3),
            "filter_col": m.group(5),
            "value": m.group(6).strip(),
        }

    def _translate_calculate_equality_filter(
        self, match: dict, dax: str, table_key: str
    ) -> tuple[str | None, str]:
        spark = {
            "SUM": "SUM",
            "AVERAGE": "AVG",
            "COUNT": "COUNT",
            "MIN": "MIN",
            "MAX": "MAX",
        }[match["agg"]]
        val = match["value"]
        up = val.upper().replace(" ", "")
        if up in ("TRUE()", "FALSE()"):
            val = "TRUE" if up == "TRUE()" else "FALSE"
        elif val.startswith("'") or val.startswith('"'):
            # A string literal — strip the DAX quote and re-emit as a safe,
            # escaped SQL literal (was an unescaped ' -> " swap; SEC finding #1).
            val = _sql_str_literal(val[1:-1])
        elif not re.fullmatch(r"-?\d+(?:\.\d+)?", val):
            # Not TRUE/FALSE and not a plain number → treat as a string value and
            # escape it rather than interpolate raw.
            val = _sql_str_literal(val)
        cond = f'source.{match["filter_col"]} = {val}'
        return f'{spark}(CASE WHEN {cond} THEN source.{match["agg_col"]} END)', ""

    def _match_countx_filter(self, dax: str, name: str) -> dict | None:
        return filtered_iterator(
            self._strip_return(self._strip_var_block(dax)), "COUNTX|COUNTAX"
        )

    def _match_averagex_filter(self, dax: str, name: str) -> dict | None:
        return filtered_iterator(
            self._strip_return(self._strip_var_block(dax)), "AVERAGEX"
        )

    def _match_calculate_filtered_aggregate(self, dax: str, name: str) -> dict | None:
        cleaned = self._strip_return(self._strip_var_block(dax))
        return dax_filtered_aggregates.match_calculate_filtered_aggregate(cleaned)

    def _match_countx_rows(self, dax: str, name: str) -> dict | None:
        cleaned = self._strip_return(self._strip_var_block(dax))
        return dax_filtered_aggregates.match_countx_rows(cleaned)

    def _translate_calculate_filtered_aggregate(
        self, match: dict, dax: str, table_key: str
    ) -> tuple[str | None, str]:
        return dax_filtered_aggregates.translate_filtered_aggregate(
            lambda func, m: self._filtered_agg(
                {"SUM": "SUM", "AVG": "AVG", "COUNT": "COUNT"}[func], m, table_key
            ),
            match,
            table_key,
        )

    def _translate_countx_rows(
        self, match: dict, dax: str, table_key: str
    ) -> tuple[str | None, str]:
        return dax_filtered_aggregates.count_rows_sql(
            lambda condition: self._dax_condition_to_sql(condition, table_key),
            match,
            table_key,
        )

    def _match_userelationship(self, dax: str, name: str) -> dict | None:
        if "USERELATIONSHIP" not in dax.upper():
            return None
        m = re.search(
            r"CALCULATE\s*\(\s*(.+?)\s*,\s*USERELATIONSHIP\s*\(\s*(\w+)\[(\w+)\]\s*,\s*(\w+)\[(\w+)\]\s*\)\s*\)",
            dax,
            re.IGNORECASE | re.DOTALL,
        )
        if m:
            return {
                "inner_expr": m.group(1),
                "fact_table": m.group(2),
                "fact_col": m.group(3),
                "dim_table": m.group(4),
                "dim_col": m.group(5),
            }
        return None

    def _match_distinctcountnoblank(self, dax: str, name: str) -> dict | None:
        if "DISTINCTCOUNTNOBLANK" not in dax.upper():
            return None
        cleaned = self._strip_var_block(dax)
        cleaned = self._strip_return(cleaned)
        up = cleaned.upper()
        if "DIVIDE(" in up or FILTER_CALL.search(up) or "VAR " in up:
            return None
        m = re.fullmatch(
            r"\s*(?:CALCULATE\s*\(\s*)?DISTINCTCOUNTNOBLANK\s*\(\s*(\w+)\[(\w+)\]\s*\)\s*\)?\s*",
            cleaned,
            re.IGNORECASE,
        )
        if m:
            return {"table": m.group(1), "column": m.group(2)}
        return None

    def _match_divide(self, dax: str, name: str) -> dict | None:
        cleaned = self._strip_var_block(dax)
        cleaned = self._strip_return(cleaned)
        if "DIVIDE(" in cleaned.upper():
            return {"raw": cleaned}
        return None

    def _match_sameperiodlastyear(self, dax: str, name: str) -> dict | None:
        if "SAMEPERIODLASTYEAR" not in dax.upper():
            return None
        clean_lines = []
        for line in dax.split("\n"):
            s = line.strip()
            if s.startswith("//"):
                continue
            if re.match(r"^var\s+(std|etd)\b", s, re.IGNORECASE):
                continue
            if re.match(
                r"^var\s+\w+\s*=\s*CALCULATE\s*\(\s*\[(PY_Start_date|PY_End_date|F_Start_date|F_End_date)\]",
                s,
                re.IGNORECASE,
            ):
                continue
            clean_lines.append(s)
        cleaned = "\n".join(clean_lines)
        m = re.search(
            r"CALCULATE\s*\(\s*SUMX\s*\(\s*FILTER\s*\(\s*(\w+)\s*,\s*(.*?)\s*\)\s*,\s*(\w+)\[(\w+)\]\s*\)\s*"
            r",\s*SAMEPERIODLASTYEAR\s*\([^)]+\)\s*\)",
            cleaned,
            re.IGNORECASE | re.DOTALL,
        )
        if m:
            return {
                "type": "sumx_filter",
                "table": m.group(1),
                "condition": m.group(2),
                "filter_table": m.group(1),
                "column": m.group(4),
            }
        return {
            "reason": (
                "TODO prior-year (SAMEPERIODLASTYEAR): needs a calendar self-join or "
                "LAG window over the period dim (e.g. join c_dim_calendar on date_py, "
                "or LAG(value) OVER (ORDER BY fiscper) for a 1-period offset). Supply "
                "the calendar date_py column to enable."
            )
        }

    def _match_selectedvalue_switch(self, dax: str, name: str) -> dict | None:
        dax_up = dax.upper()
        if "SELECTEDVALUE" in dax_up and "SWITCH" in dax_up:
            return {"reason": "SELECTEDVALUE+SWITCH (parameterized)"}
        if "SELECTEDVALUE" in dax_up:
            return {"reason": "SELECTEDVALUE (requires slicer context)"}
        return None

    # ── Translate functions ──────────────────────────────────────────────

    def _translate_noop(
        self, match: dict, dax: str, table_key: str
    ) -> tuple[str | None, str]:
        return None, match.get("reason", "Not translatable")

    def _translate_sameperiodlastyear(
        self, match: dict, dax: str, table_key: str
    ) -> tuple[str | None, str]:
        if match.get("type") != "sumx_filter":
            return None, match.get("reason", "SAMEPERIODLASTYEAR (requires window)")
        sql, reason = self._filtered_agg("SUM", match, table_key)
        return (sql, "__SAMEPERIODLASTYEAR__") if sql else (None, reason)

    def _translate_simple_sum(
        self, match: dict, dax: str, table_key: str
    ) -> tuple[str | None, str]:
        col = match["column"]
        return f"SUM(source.{col})", ""

    def _match_sumx_terms(self, dax: str, name: str) -> dict | None:
        return match_sumx_terms(self._strip_return(self._strip_var_block(dax)))

    def _translate_sumx_terms(
        self, match: dict, dax: str, table_key: str
    ) -> tuple[str | None, str]:
        return translate_sumx_terms(match, table_key)

    def _translate_simple_sumx(
        self, match: dict, dax: str, table_key: str
    ) -> tuple[str | None, str]:
        col = match["column"]
        return f"SUM(source.{col})", ""

    def _translate_countx(
        self, match: dict, dax: str, table_key: str
    ) -> tuple[str | None, str]:
        return self._filtered_agg("COUNT", match, table_key)

    def _translate_averagex(
        self, match: dict, dax: str, table_key: str
    ) -> tuple[str | None, str]:
        return self._filtered_agg("AVG", match, table_key)

    def _translate_userelationship(
        self, match: dict, dax: str, table_key: str
    ) -> tuple[str | None, str]:
        """CALCULATE(expr, USERELATIONSHIP(T[col], D[col])) -> translate expr with alternate join alias."""
        inner_result = self.translate_expression(match["inner_expr"], table_key)
        if inner_result:
            # Emitted as is: the alternate relationship's join is not applied.
            return inner_result, ""
        return None, "USERELATIONSHIP inner expression not translatable"

    def _translate_distinctcountnoblank(
        self, match: dict, dax: str, table_key: str
    ) -> tuple[str | None, str]:
        col = match["column"]
        return f"COUNT(DISTINCT source.{col})", ""

    def _translate_divide(
        self, match: dict, dax: str, table_key: str
    ) -> tuple[str | None, str]:
        raw = match["raw"]
        inner = self._extract_divide_args(raw)
        if inner is None:
            return None, "Could not parse DIVIDE arguments"
        num_dax, den_dax = inner
        num_result = self.translate_expression(num_dax.strip(), table_key)
        den_result = self.translate_expression(den_dax.strip(), table_key)
        if num_result and den_result:
            return divide_or_reason(num_result, den_result, divide_alternate(raw))
        return None, "DIVIDE sub-expression not translatable"
