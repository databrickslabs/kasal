"""DAX Translator — pattern-based DAX→SQL translator with ordered registry."""

from __future__ import annotations

import re
from typing import Callable, Iterable

from . import approximations, dax_patterns
from .data_classes import TranslateFn, TranslationResult
from .dax_aggregate_patterns import DaxAggregatePatternMixin
from .dax_condition_sql import DaxConditionMixin
from .dax_filtered_iterator_sums import match_filtered_iterator_sum
from .dax_measure_refs import (
    DaxMeasureRefMixin,
    _outer_calculate_filters,
    divide_call_bounds,
)
from .dax_model_tables import unknown_table_reference
from .dax_preclean import preclean_dax, unwrap_keepfilters
from .dax_scalar_converters import DaxScalarConvertersMixin
from .dax_sumx_filters import DaxSumxFilterMixin
from .filter_reach import (
    dax_table_names,
    drop_non_filtering_filters,
    filter_reach,
    model_mentions,
)
from .placeholder_sql import usable_resolutions
from .sql_measure_sanitizer import sanitize_measure_name
from .translation_sentinels import is_sentinel, split_sentinel
from .utils import to_snake_case


class DaxTranslator(
    DaxAggregatePatternMixin,
    DaxConditionMixin,
    DaxScalarConvertersMixin,
    DaxSumxFilterMixin,
    DaxMeasureRefMixin,
):
    """Pattern-based DAX→SQL translator with ordered registry.

    The pattern families live in mixins: simple aggregates, filters, DIVIDE and
    prior-year (``dax_aggregate_patterns``), filtered SUMX (``dax_sumx_filters``), measure
    references (``dax_measure_refs``), scalar/date converters (``dax_scalar_converters``)
    and FILTER conditions (``dax_condition_sql``).
    """

    def __init__(self, config: dict | None = None):
        cfg = config or {}
        self.filter_sets = cfg.get("filter_sets", {})
        self.column_overrides: dict[str, str] = cfg.get("column_overrides", {})
        self._fact_join_map_cfg = cfg.get("fact_join_map", {})
        # A "TODO: fill SQL expression" note is no resolution (placeholder_sql).
        self._measure_resolutions = usable_resolutions(cfg.get("measure_resolutions"))
        self._dim_alias_map: dict[str, str] = cfg.get("dim_alias_map", {})
        # Every table of the model: a DAX qualifier naming one of them that the
        # view does not own is a foreign-table reference (see _is_foreign_table).
        self._model_tables: frozenset[str] = frozenset(cfg.get("model_tables") or [])
        self._cwc_filter_column: str = cfg.get("cwc_filter_column", "")
        # Option ``approximations``: a rule may write a labelled approximation (context_removal).
        self.approximate: bool = approximations.enabled(cfg)
        self._fact_joins: list[dict] = []
        self._source_col_map: dict[str, str] = {}
        self._relationships: list[dict] = []
        self._reach_cache: dict[str, frozenset[str] | None] = {}
        # The view being translated: match functions get DAX only, so translate() records it.
        self._view_key: str = ""
        self._patterns: list[tuple[str, Callable, TranslateFn]] = []
        self._register_patterns()

    def set_model_tables(self, tables: Iterable[str]) -> None:
        """Every table of the model. A ``Table[col]`` of the DAX that names a table outside
        this set (and not the view) has no column in the view, so the measure is a gap.
        """
        self._model_tables = frozenset(t for t in tables if t)

    def set_model_relationships(self, relationships: list[dict]) -> None:
        """The model's full relationship list. Without it no predicate is dropped (a list
        that is not known says nothing about which tables filter a fact)."""
        self._relationships = [r for r in relationships if isinstance(r, dict)]
        self._reach_cache = {}

    def _drop_non_filtering_filters(
        self, dax: str, table_key: str
    ) -> tuple[str, list[str]]:
        """``(DAX, tables)``: the CALCULATE predicates on tables that do not filter the fact
        ``table_key`` are taken out, and the tables are returned for the measure's comment.
        """
        if not self._relationships or not table_key:
            return dax, []
        if table_key not in self._reach_cache:
            known = model_mentions(table_key, self._relationships)
            self._reach_cache[table_key] = (
                filter_reach(table_key, self._relationships) if known else None
            )
        reach = self._reach_cache[table_key]
        if reach is None:
            return dax, []
        return drop_non_filtering_filters(dax, table_key, reach)

    def _register_patterns(self) -> None:
        """Register translation patterns in priority order. First match wins."""
        # ── Defect-class matchers (IDOR/DQA post-mortem M1–M5, M9, M11) ──
        # Prepended FIRST so they win over the generic catch-alls AND before
        # quick_reject (M4's `IF(ISBLANK(...), BLANK(), 1 - x)` would otherwise be
        # dropped as an "ISBLANK+BLANK guard"). Each returns None unless it fully
        # parses its shape, so anything else falls straight through. Logic lives in
        # dax_patterns (keeps this module from growing); translate_fn is bound to
        # this translator so it can read _measure_resolutions.
        defect = [
            (name, mfn, (lambda m, d, tk, _tf=tfn: _tf(m, d, tk, self)))
            for name, mfn, tfn in dax_patterns.DEFECT_PATTERNS
        ]
        self._patterns = defect + [
            ("quick_reject", self._match_quick_reject, self._translate_noop),
            (
                "sameperiodlastyear",
                self._match_sameperiodlastyear,
                self._translate_sameperiodlastyear,
            ),
            ("simple_sum", self._match_simple_sum, self._translate_simple_sum),
            ("simple_agg", self._match_simple_agg, self._translate_simple_agg),
            (
                "calculate_equality_filter",
                self._match_calculate_equality_filter,
                self._translate_calculate_equality_filter,
            ),
            ("simple_sumx", self._match_simple_sumx, self._translate_simple_sumx),
            ("sumx_terms", self._match_sumx_terms, self._translate_sumx_terms),
            (
                "filtered_iterator_sum",
                lambda dax, name: match_filtered_iterator_sum(dax, self._view_key),
                self._translate_filtered_iterator_sum,
            ),
            (
                "calculate_sumx_vars_divide",
                self._match_calc_sumx_vars_divide,
                self._translate_calc_sumx_vars_divide,
            ),
            (
                "calculate_sumx_filter_inner",
                self._match_calculate_sumx_filter_inner,
                self._translate_sumx_parts,
            ),
            (
                "calculate_sumx_filter_outer",
                self._match_calculate_sumx_filter_outer,
                self._translate_sumx_parts,
            ),
            ("sumx_filter", self._match_sumx_filter, self._translate_sumx_parts),
            ("countx_filter", self._match_countx_filter, self._translate_countx),
            ("averagex_filter", self._match_averagex_filter, self._translate_averagex),
            (
                "calculate_filtered_aggregate",
                self._match_calculate_filtered_aggregate,
                self._translate_calculate_filtered_aggregate,
            ),
            ("countx_rows", self._match_countx_rows, self._translate_countx_rows),
            (
                "userelationship",
                self._match_userelationship,
                self._translate_userelationship,
            ),
            (
                "calculate_measure_ref",
                self._match_calculate_measure_ref,
                self._translate_calculate_measure_ref,
            ),
            (
                "distinctcountnoblank",
                self._match_distinctcountnoblank,
                self._translate_distinctcountnoblank,
            ),
            # Deterministic scalar/date converters (field-eng parity). These run
            # BEFORE the generic divide/switch catch-alls and are in the trivial
            # fast-path so they're handled without an LLM call in llm_first mode.
            ("date_part", self._match_date_part, self._translate_date_part),
            ("datediff", self._match_datediff, self._translate_datediff),
            ("rankx", self._match_rankx, self._translate_rankx),
            ("edate_eomonth", self._match_edate_eomonth, self._translate_edate_eomonth),
            (
                "firstlastnonblank",
                self._match_firstlastnonblank,
                self._translate_firstlastnonblank,
            ),
            ("format_func", self._match_format_func, self._translate_format_func),
            (
                "divide_calculate_measure_ref",
                self._match_divide_calculate_measure_ref,
                self._translate_divide_calculate_measure_ref,
            ),
            ("divide", self._match_divide, self._translate_divide),
            (
                "selectedvalue_switch",
                self._match_selectedvalue_switch,
                self._translate_noop,
            ),
        ]

    def set_fact_joins(self, fact_joins: list[dict]) -> None:
        """Set current fact joins for cross-table resolution."""
        self._fact_joins = fact_joins

    def set_source_col_map(self, col_map: dict[str, str]) -> None:
        """Map a same-fact physical column to the source SELECT's OUTPUT column.

        A pre-aggregating source (``SUM(kbi_value) AS value``) exposes the column
        under its alias (``value``), so a measure that would emit ``source.kbi_value``
        must instead emit ``source.value`` to resolve. Keyed physical→alias.
        """
        self._source_col_map = col_map or {}

    # In llm_first mode, only these patterns run as the regex fast-path (Step 3.8):
    # display-artifact rejects + the trivial single-column, high-confidence
    # aggregations. Everything else falls through to the LLM-first translator.
    # Defect-class matchers (dax_patterns.DEFECT_FAST_PATH) join the fast-path via
    # the union below — deterministic, exact, reproducible, so they run in
    # llm_first mode instead of burning an LLM call.
    _TRIVIAL_FAST_PATH = dax_patterns.DEFECT_FAST_PATH | frozenset(
        {
            "quick_reject",
            "simple_sum",
            "simple_agg",
            "calculate_equality_filter",
            "simple_sumx",
            "sumx_terms",
            "filtered_iterator_sum",
            "distinctcountnoblank",
            # Deterministic scalar/date converters — cheap, reproducible, no LLM.
            "date_part",
            "datediff",
            "rankx",
            "edate_eomonth",
            "firstlastnonblank",
            "format_func",
            # Promoted bread-and-butter converters: these emit clean, correct SQL
            # (verified through process_table→emit_yaml — FILTER aliases normalize to
            # source., no leakage/drops), so they run deterministically instead of
            # burning an LLM call in llm_first mode. DIVIDE is ANSI-safe
            # (SUM(a)/NULLIF(SUM(b),0)). Deliberately EXCLUDES: userelationship
            # (drops alt-relationship join semantics — LLM+join-context does better),
            # selectedvalue_switch (noop by design), sameperiodlastyear (narrow
            # conditional window measure — keep its existing path).
            "divide",
            "divide_calculate_measure_ref",
            "calculate_measure_ref",
            "sumx_filter",
            "countx_filter",
            "averagex_filter",
            "calculate_filtered_aggregate",
            "countx_rows",
        }
        # DELIBERATELY NOT in the fast-path (route to the skill-corpus LLM):
        #   calculate_sumx_vars_divide, calculate_sumx_filter_inner/outer.
        # The reference benchmark proved these regex matchers claim complex multi-var
        # DAX (var a=CALCULATE(SUMX(FILTER..)); DIVIDE(a, b-c)) but silently DROP
        # the denominator / leave dangling `res1`/`b` identifiers — producing
        # clean-looking but WRONG SQL, and (worse) blocking the LLM that CAN
        # translate the full ratio. Excluding them lets llm_first route these to
        # the LLM; the lost-component guard is the backstop if the LLM also fails.
    )

    def translate(
        self, measure: dict, table_key: str, trivial_only: bool = False
    ) -> TranslationResult:
        """Translate a single DAX measure to SQL using the pattern registry.

        ``trivial_only`` (llm_first mode): run ONLY the fast-path matchers
        (``_TRIVIAL_FAST_PATH``) — display-artifact rejects, single-column
        aggregations, deterministic scalar/date converters, and the verified
        bread-and-butter converters (DIVIDE, SUMX/COUNTX/AVERAGEX filters,
        CALCULATE measure-refs) that emit clean SQL. Any measure not handled by
        those returns untranslatable so the caller routes it to the skill-corpus
        LLM translator. The remaining complex matchers (userelationship,
        selectedvalue_switch, sameperiodlastyear) are not deleted — they simply
        aren't the primary path in llm_first mode.
        """
        name = measure.get("measure_name", "")
        self._view_key = table_key
        dax = self._preclean_dax(measure.get("dax_expression", ""))
        keep_filters = re.search(r"\bKEEPFILTERS\s*\(", dax, re.IGNORECASE) is not None
        dax = unwrap_keepfilters(
            dax, lambda p: self._keepfilters_accepted(p, table_key)
        )
        if re.search(r"\bEXTERNALMEASURE\s*\(", dax, re.IGNORECASE):
            # A measure of another model (DirectQuery to Analysis Services): never part of a
            # translation, and not routed to the LLM either (table_processor).
            return TranslationResult(
                measure_name=sanitize_measure_name(
                    to_snake_case(measure.get("original_name", name))
                ),
                original_name=measure.get("original_name", name),
                sql_expr=None,
                is_translatable=False,
                skip_reason="EXTERNALMEASURE: a measure of another model is not translatable",
                dax_expression=dax,
                confidence="none",
                category="external_measure",
            )
        wrapped, outer = _outer_calculate_filters(dax.strip())
        if (
            outer
            and "DIVIDE" in wrapped.upper()
            and not self._keepfilters_accepted(outer, table_key)
        ):
            # The DIVIDE translations below read the numerator and denominator and drop this
            # filter: a filter on a model dimension wrapping a DIVIDE is not translated.
            return TranslationResult(
                measure_name=sanitize_measure_name(
                    to_snake_case(measure.get("original_name", name))
                ),
                original_name=measure.get("original_name", name),
                sql_expr=None,
                is_translatable=False,
                skip_reason="CALCULATE filter on a model dimension wraps DIVIDE",
                dax_expression=dax,
                confidence="none",
                category="unassigned",
            )
        # A predicate on a table that does not filter this fact has no effect in Power BI and
        # no join in the view: it is left out before any translation (rules and LLM alike).
        dax, dropped_filter_tables = self._drop_non_filtering_filters(dax, table_key)
        dropped = tuple(dropped_filter_tables)
        original_name = measure.get("original_name", name)
        # M8: guarantee a valid [a-z0-9_] identifier (dots, parens, &, commas out).
        # to_snake_case already does this; sanitize_measure_name makes the invariant
        # explicit and holds even if an upstream name path changes.
        snake = sanitize_measure_name(to_snake_case(original_name))
        unknown = self._unknown_table_reference(dax, table_key)
        if unknown:
            # A column of a table the model does not have: the SQL would read this view's
            # rows for it (a term of the measure from another table, never a filter of it).
            return TranslationResult(
                measure_name=snake,
                original_name=original_name,
                sql_expr=None,
                is_translatable=False,
                skip_reason=f"references table {unknown}, which the model does not have",
                dax_expression=dax,
                confidence="none",
                category="unassigned",
                dropped_filter_tables=dropped,
            )

        for pattern_name, match_fn, translate_fn in self._patterns:
            if trivial_only and pattern_name not in self._TRIVIAL_FAST_PATH:
                continue
            match = match_fn(dax, name)
            if match is not None:
                sql, skip_reason = translate_fn(match, dax, table_key)
                # llm_first: if a fast-path matcher produced SQL that DROPPED a DAX
                # component (ratio denominator, prior-year shift, exclusion) — i.e.
                # the regex claimed a measure it can't fully handle — reject it here
                # so the caller routes it to the skill-corpus LLM (which CAN do the
                # full ratio) rather than shipping a silently-wrong bare aggregate.
                # Also after a predicate was left out: the rewritten DAX is what is translated,
                # and a rule that drops a component of it (a ratio's denominator) is not trusted.
                if (trivial_only or dropped) and sql:
                    from .sql_measure_sanitizer import detect_lost_dax_component

                    if detect_lost_dax_component(dax, sql):
                        return TranslationResult(
                            measure_name=snake,
                            original_name=original_name,
                            sql_expr=None,
                            is_translatable=False,
                            skip_reason="routed to LLM (fast-path dropped a DAX component)",
                            dax_expression=dax,
                            confidence="none",
                            category="unassigned",
                            dropped_filter_tables=dropped,
                        )
                sentinel = split_sentinel(skip_reason)
                skip_reason = sentinel.skip_reason
                return TranslationResult(
                    measure_name=snake,
                    original_name=original_name,
                    sql_expr=sql,
                    is_translatable=sql is not None,
                    skip_reason=skip_reason,
                    dax_expression=dax,
                    confidence="high" if sql else "none",
                    category="single_table" if sql else "unassigned",
                    window_spec=sentinel.window_spec,
                    removed_context=sentinel.removed_context,
                    keep_filters=keep_filters,
                    dropped_filter_tables=dropped,
                )

        return TranslationResult(
            measure_name=snake,
            original_name=original_name,
            sql_expr=None,
            is_translatable=False,
            skip_reason="No matching pattern",
            dax_expression=dax,
            confidence="none",
            category="unassigned",
            dropped_filter_tables=dropped,
        )

    def _unknown_table_reference(self, dax: str, table_key: str) -> str | None:
        """The first table of the DAX that the model does not have (see dax_model_tables)."""
        return unknown_table_reference(
            dax,
            table_key,
            self._model_tables,
            self._dim_alias_map,
            self._fact_join_map_cfg,
        )

    def translate_expression(self, dax_expr: str, table_key: str) -> str | None:
        """Translate a sub-expression (used by DIVIDE for numerator/denominator)."""
        for pattern_name, match_fn, translate_fn in self._patterns:
            if pattern_name in ("quick_reject", "selectedvalue_switch", "divide"):
                continue
            match = match_fn(dax_expr, "")
            if match is not None:
                sql, reason = translate_fn(match, dax_expr, table_key)
                return None if is_sentinel(reason) else sql
        # Simple table[col] reference
        m = re.match(r"\s*(\w+)\[(\w+)\]\s*$", dax_expr)
        if m:
            return f"SUM(source.{m.group(2)})"
        return None

    # ── Helpers ──────────────────────────────────────────────────────────

    @staticmethod
    def _preclean_dax(dax: str) -> str:
        """PROP-6: strip DAX comments and normalize BLANK() before translation."""
        return preclean_dax(dax)

    @staticmethod
    def _extract_divide_args(text: str) -> tuple[str, str] | None:
        """Extract numerator and denominator from DIVIDE(num, den[, alt_result]).

        DAX DIVIDE has an optional THIRD argument (the value returned when the
        denominator is 0/blank). We must split on BOTH top-level commas and return
        only args 1 and 2 — otherwise the denominator captures ``den, alt_result``
        and downstream produces malformed ``NULLIF(den, alt, 0)`` (invalid SQL, 3
        args). The alternate result is read separately by ``divide_alternate``.
        """
        m = re.search(r"DIVIDE\s*\(", text, re.IGNORECASE)
        if not m:
            return None
        start = m.end()
        pos, commas = divide_call_bounds(text, start)
        if not commas:
            return None
        num = text[start : commas[0]].strip()
        # Denominator ends at the 2nd top-level comma if present (alt_result), else
        # at the closing paren.
        den_end = commas[1] if len(commas) >= 2 else pos
        den = text[commas[0] + 1 : den_end].strip()
        return num, den

    @staticmethod
    def _strip_var_block(dax: str) -> str:
        """Strip comment lines and leading whitespace."""
        lines = []
        for line in dax.split("\n"):
            stripped = line.strip()
            if stripped.startswith("//"):
                continue
            lines.append(stripped)
        return "\n".join(lines).strip()

    @staticmethod
    def _strip_return(text: str) -> str:
        """Strip trailing RETURN keyword."""
        return re.sub(r"\breturn\s*$", "", text, flags=re.IGNORECASE).strip()

    def _keepfilters_accepted(self, predicate: str, table_key: str) -> bool:
        """Whether a KEEPFILTERS predicate may be unwrapped: it reads the fact's own columns,
        or only tables the model does not describe. A predicate on a model dimension stays
        wrapped (refused): its column is not a fact column, and the view has no join to it.
        """
        others = {t.lower() for t in dax_table_names(predicate)} - {table_key.lower()}
        if not others:
            return True
        related = {
            str(r.get(end) or "").lower()
            for r in self._relationships
            for end in ("from_table", "to_table")
        }
        return not others & (related | {k.lower() for k in self._dim_alias_map})
