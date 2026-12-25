"""DAX measure-reference patterns: ``CALCULATE([Measure], <filters>)`` and DIVIDE over them.

Mixed into ``DaxTranslator``. A ``[Measure]`` reference resolves through the configured
``measure_resolutions`` (its base SQL plus base filters); the CALCULATE filter arguments are
added as row filters. Also the post-processing that resolves the bare ``[Measure]`` refs and
the DIVIDE calls left in an already translated expression.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

from .context_removal import translate_ref
from .dax_condition_sql import split_top_level_args
from .dax_var_chain import divide_alternate
from .sql_division import divide_or_reason

# `var <name> =` and `return` boundaries of a var chain, across the whole text.
_VAR_OR_RETURN = re.compile(r"\bvar\s+(\w+)\s*=\s*|\breturn\b", re.IGNORECASE)


def _outer_calculate_filters(text: str) -> tuple[str, str]:
    """``CALCULATE(<body>, <f1>, ...)`` as ``("CALCULATE(<body>)", "<f1>, ...")``; the text
    unchanged with "" when it is not one CALCULATE call with filter arguments after the body.
    """
    head = re.match(r"\s*CALCULATE\s*\(", text, re.IGNORECASE)
    if not head:
        return text, ""
    depth, pos = 1, head.end()
    while pos < len(text) and depth:
        if text[pos] == "(":
            depth += 1
        elif text[pos] == ")":
            depth -= 1
        pos += 1
    if depth or text[pos:].strip():
        return text, ""
    args = split_top_level_args(text[head.end() : pos - 1])
    if len(args) < 2:
        return text, ""
    return f"CALCULATE({args[0]})", ", ".join(args[1:])


def divide_call_bounds(text: str, start: int) -> tuple[int, list[int]]:
    """``(close, commas)`` of a DIVIDE call whose arguments begin at ``start``: the position
    of its closing paren (the end of the text when it has none) and of its top-level commas.
    """
    depth = 1
    pos = start
    commas: list[int] = []
    while pos < len(text) and depth > 0:
        if text[pos] == "(":
            depth += 1
        elif text[pos] == ")":
            depth -= 1
            if depth == 0:
                break
        elif text[pos] == "," and depth == 1:
            commas.append(pos)
        pos += 1
    return pos, commas


def _resolve_var_chain(text: str) -> str:
    """The expression of ``var NAME = VALUE ... return EXPR`` with each var substituted.

    Works whether the vars are on separate lines OR collapsed onto one line (they are
    single-line after measure-ref substitution) — a line-based split captures only the
    first var and drops the rest, collapsing num==denom on ratios.
    """
    var_map: dict[str, str] = {}
    marks = list(_VAR_OR_RETURN.finditer(text))
    expr = ""
    if marks:
        for i, mk in enumerate(marks):
            seg_end = marks[i + 1].start() if i + 1 < len(marks) else len(text)
            segment = text[mk.end() : seg_end].strip()
            if mk.group(1):  # a `var NAME =` boundary
                if segment:
                    var_map[mk.group(1)] = segment
            else:  # the `return` boundary
                expr = segment
        if not expr:
            # No explicit return — the last var IS the result (rare).
            expr = list(var_map.values())[-1] if var_map else text.strip()
    else:
        expr = text.strip()
    for vn in sorted(var_map.keys(), key=len, reverse=True):
        expr = re.sub(rf"\b{re.escape(vn)}\b", var_map[vn], expr)
    return expr


def _replace_divide_call(sql: str, m: re.Match[str]) -> str | None:
    """``sql`` with the DIVIDE call ``m`` opens rewritten as SQL division; None when it is
    left as it is (no second argument, more than three, or a non-constant alternate).

    DIVIDE(a, b[, alt]): the alternate result is kept (sql_division), not folded into the
    denominator. A non-constant one leaves the DIVIDE as it is, and the guards refuse the
    measure.
    """
    start = m.end()
    pos, commas = divide_call_bounds(sql, start)
    if not commas:
        return None
    args = split_top_level_args(sql[start:pos])
    if len(args) > 3:
        return None
    replacement, _reason = divide_or_reason(
        args[0].strip(),
        args[1].strip(),
        args[2].strip() if len(args) == 3 else None,
    )
    if replacement is None:
        return None
    return sql[: m.start()] + replacement + sql[pos + 1 :]


class DaxMeasureRefMixin:
    # Members of the host (DaxTranslator) these patterns use; declared for type checks.
    _measure_resolutions: dict[str, dict]
    _view_key: str

    if TYPE_CHECKING:

        @staticmethod
        def _strip_var_block(dax: str) -> str: ...

        @staticmethod
        def _strip_return(text: str) -> str: ...

        @staticmethod
        def _extract_divide_args(text: str) -> tuple[str, str] | None: ...

        def _keepfilters_accepted(self, predicate: str, table_key: str) -> bool: ...

        def _dax_condition_to_sql(self, condition: str, table_key: str) -> str: ...

    # Slicer-scalar date-window pickers used as scaffolding (var std = CALCULATE
    # ([F_Start_date]) …). They are NOT real measure-refs — treating them as such
    # makes the measure-ref matchers claim a var-chain measure and then fail on
    # "Cannot resolve [F_Start_date]", dropping measures (e.g. the fact_pe002
    # EPL/CIP join-alias DIVIDE ratios) that the var-chain LLM path handles fine.
    _SCAFFOLD_REFS = re.compile(r"^(?:F|PY)_(?:START|END)_DATE$", re.IGNORECASE)

    def _match_calculate_measure_ref(self, dax: str, name: str) -> dict | None:
        cleaned = self._strip_var_block(dax)
        cleaned = self._strip_return(cleaned)
        if "DIVIDE(" in cleaned.upper() or "DIVIDE (" in cleaned.upper():
            return None
        refs = self._find_calculate_measure_refs(cleaned)
        if not refs:
            return None
        return {"cleaned": cleaned, "refs": refs}

    def _match_divide_calculate_measure_ref(self, dax: str, name: str) -> dict | None:
        cleaned = self._strip_var_block(dax)
        cleaned = self._strip_return(cleaned)
        up = cleaned.upper()
        if "DIVIDE(" not in up and "DIVIDE (" not in up:
            return None
        # CALCULATE(DIVIDE(...), <filters>): the outer filters apply to every measure the
        # DIVIDE reads, so they are added to each reference and taken off the wrapper.
        cleaned, outer = _outer_calculate_filters(cleaned)
        if outer and not self._keepfilters_accepted(outer, self._view_key):
            return None  # an outer filter on a model dimension: not translated
        refs = self._find_calculate_measure_refs(cleaned)
        if not refs:
            return None
        if outer:
            refs = [
                {
                    **r,
                    "filter_text": ", ".join(p for p in (r["filter_text"], outer) if p),
                }
                for r in refs
            ]
        return {"cleaned": cleaned, "refs": refs}

    def _translate_calculate_measure_ref(
        self, match: dict, dax: str, table_key: str
    ) -> tuple[str | None, str]:
        refs = match["refs"]
        if len(refs) == 1:
            r = refs[0]
            extra = self._parse_calculate_filters(r["filter_text"], table_key)
            if extra is None:
                return translate_ref(self, r, table_key)
            sql = self._resolve_measure_ref(r["ref_name"], extra)
            return (sql, "") if sql else (None, f'Cannot resolve [{r["ref_name"]}]')
        resolved, reason = self._substitute_measure_refs(
            match["cleaned"], refs, table_key
        )
        if resolved is None:
            return None, reason
        result = self._cleanup_resolved_text(resolved)
        return (result, "") if result else (None, "Could not finalize expression")

    def _translate_divide_calculate_measure_ref(
        self, match: dict, dax: str, table_key: str
    ) -> tuple[str | None, str]:
        resolved, reason = self._substitute_measure_refs(
            match["cleaned"], match["refs"], table_key
        )
        if resolved is None:
            return None, reason
        expr = self._strip_bare_calculate(_resolve_var_chain(resolved))
        inner = self._extract_divide_args(expr)
        if not inner:
            return None, "Could not extract DIVIDE args after resolution"
        num_sql, den_sql = inner
        final, reason = divide_or_reason(
            num_sql.strip(), den_sql.strip(), divide_alternate(expr)
        )
        return (self._resolve_remaining_dax(final), "") if final else (None, reason)

    def _substitute_measure_refs(
        self, text: str, refs: list[dict], table_key: str
    ) -> tuple[str | None, str]:
        """``text`` with each ``CALCULATE([M], <filters>)`` of ``refs`` replaced by its SQL,
        or ``(None, reason)`` when a filter or a reference cannot be translated."""
        result = text
        for r in reversed(refs):
            extra = self._parse_calculate_filters(r["filter_text"], table_key)
            if extra is None:
                return None, f'Untranslatable CALCULATE filter: {r["filter_text"]}'
            sql = self._resolve_measure_ref(r["ref_name"], extra)
            if not sql:
                return None, f'Cannot resolve [{r["ref_name"]}]'
            result = result[: r["start"]] + f"({sql})" + result[r["end"] :]
        return result, ""

    def _find_calculate_measure_refs(self, text: str) -> list[dict]:
        """Find CALCULATE([MeasureRef], filter) patterns in text.

        Scaffolding date-picker refs (``[F_Start_date]`` etc.) are skipped — they
        are display-window scalars, not measures to resolve.
        """
        refs = []
        for m in re.finditer(r"CALCULATE\s*\(\s*\[([^\]]+)\]", text, re.IGNORECASE):
            ref_name = m.group(1)
            if self._SCAFFOLD_REFS.match(ref_name.strip()):
                continue  # skip slicer-scalar date-window scaffolding
            calc_start = m.start()
            paren_start = text.index("(", m.start()) + 1
            depth = 1
            pos = paren_start
            while pos < len(text) and depth > 0:
                if text[pos] == "(":
                    depth += 1
                elif text[pos] == ")":
                    depth -= 1
                pos += 1
            calc_end = pos
            inner = text[paren_start : calc_end - 1]
            bracket_end = inner.index("]") + 1
            filter_text = inner[bracket_end:].strip()
            if filter_text.startswith(","):
                filter_text = filter_text[1:].strip()
            refs.append(
                {
                    "ref_name": ref_name,
                    "filter_text": filter_text,
                    "start": calc_start,
                    "end": calc_end,
                }
            )
        return refs

    def _parse_calculate_filters(
        self, filter_text: str, table_key: str
    ) -> list[str] | None:
        """Parse CALCULATE filter arguments into SQL conditions.

        ``None`` when any filter argument cannot be translated in full: the
        measure is then a gap, never the same measure with a filter missing.
        """
        if not filter_text:
            return []
        conditions = []
        for part in split_top_level_args(filter_text):
            part = part.strip()
            if not part:
                continue
            if part.upper().startswith("ALL("):
                # Removing filter context is not a row filter: the measure is not the same
                # measure with the filter left out (see sql_measure_sanitizer, 1c).
                return None
            fm = re.match(
                r"FILTER\s*\(\s*(\w+)\s*,\s*(.+)\s*\)\s*$",
                part,
                re.IGNORECASE | re.DOTALL,
            )
            cond = self._dax_condition_to_sql(fm.group(2) if fm else part, table_key)
            if not cond:
                return None
            conditions.append(cond)
        return conditions

    def _resolve_measure_ref(
        self, ref_name: str, extra_filters: list[str]
    ) -> str | None:
        """Resolve a [MeasureRef] to SQL using known resolutions."""
        resolution = self._measure_resolutions.get(ref_name)
        if not resolution:
            return None
        base_expr: str = resolution.get("base_expr", "")
        base_filters = list(resolution.get("base_filters", []))
        all_filters = base_filters + extra_filters
        if all_filters:
            return f"{base_expr} FILTER (WHERE {' AND '.join(all_filters)})"  # joins resolved predicates (escaped literals) — nosemgrep: tmp.databricks.sql-injection.fstring-where
        return base_expr

    @staticmethod
    def _strip_bare_calculate(text: str) -> str:
        while True:
            m = re.search(r"CALCULATE\s*\(\s*(?!\[)", text, re.IGNORECASE)
            if not m:
                break
            start = text.index("(", m.start()) + 1
            depth = 1
            pos = start
            while pos < len(text) and depth > 0:
                if text[pos] == "(":
                    depth += 1
                elif text[pos] == ")":
                    depth -= 1
                pos += 1
            inner = text[start : pos - 1]
            text = text[: m.start()] + inner + text[pos:]
        return text

    def _bare_ref_sql(self, m: re.Match[str]) -> str:
        """The SQL of a bare ``[MeasureRef]``: its resolution, else an UNRESOLVED marker."""
        ref_name = m.group(1)
        resolution = self._measure_resolutions.get(ref_name)
        if resolution:
            base: str = resolution["base_expr"]
            filters = resolution.get("base_filters", [])
            if filters:
                return f"{base} FILTER (WHERE {' AND '.join(filters)})"  # joins resolved predicates (escaped literals) — nosemgrep: tmp.databricks.sql-injection.fstring-where
            return base
        return f"1 /* UNRESOLVED: [{ref_name.replace('*/', '* /').replace('/*', '/ *')}] */"

    def _resolve_remaining_dax(self, sql: str) -> str:
        """Post-process SQL to resolve bare [MeasureRef] and remaining DIVIDE()."""
        sql = re.sub(r"(?<!\w)\[([^\]]+)\]", self._bare_ref_sql, sql)
        for _ in range(5):
            m = re.search(r"DIVIDE\s*\(", sql, re.IGNORECASE)
            if not m:
                break
            replaced = _replace_divide_call(sql, m)
            if replaced is None:
                break
            sql = replaced
        return sql

    @staticmethod
    def _cleanup_resolved_text(text: str) -> str | None:
        lines = text.split("\n")
        out: list[str] = []
        for line in lines:
            s = line.strip()
            if re.match(r"^var\s+", s, re.IGNORECASE):
                continue
            if s.lower().startswith("return "):
                s = s[7:]
            s = re.sub(
                r"^if\s*\(\s*ISBLANK\s*\(\s*\w+\s*\)\s*,\s*0\s*,\s*(\w+)\s*\)\s*$",
                "",
                s,
                flags=re.IGNORECASE,
            )
            if s:
                out.append(s)
        return " ".join(out).strip() or None
