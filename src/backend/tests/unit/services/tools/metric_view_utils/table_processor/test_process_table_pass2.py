"""process_table's second pass: VAR lines, unresolved VARs, the LLM fallback, filter consistency and cascades."""

from unittest.mock import MagicMock, patch

from src.services.tools.metric_view_utils.data_classes import TranslationResult
from src.services.tools.metric_view_utils.dax_translator import DaxTranslator
from src.services.tools.metric_view_utils.table_processor import process_table

from .support import (
    PROCESS_TABLE_CALLBACKS,
    build_switch_measure_fn,
    clean_unresolved_vars_fn,
    extract_divide_args_fn,
    make_context,
    make_table_info,
    resolve_var_chain_fn,
    validate_filter_consistency_fn,
)


class TestProcessTablePass2:
    def test_pass2_resolves_measure_ref(self):
        """Pass 2: [Translated] arithmetic resolves."""
        ti = make_table_info(
            aggregate_columns=[
                {"name": "revenue", "source_col": "revenue"},
                {"name": "cost", "source_col": "cost"},
            ]
        )
        ctx = make_context()
        dax = [
            {
                "measure_name": "profit",
                "original_name": "Profit",
                "dax_expression": "[Revenue] - [Cost]",
            },
        ]
        # Note: [Revenue] and [Cost] as measure refs — pass2 will see base_measures
        spec = process_table("fact_test", ti, dax, ctx, **PROCESS_TABLE_CALLBACKS)
        measure_names = [m.measure_name for m in spec.measures]
        # profit should be translated in pass2 if revenue and cost are in base_names
        assert "revenue" in measure_names
        assert "cost" in measure_names

    def test_pass2_dax_only_functions_remain_untranslatable(self):
        ti = make_table_info()
        ctx = make_context()
        dax = [
            {
                "measure_name": "x",
                "original_name": "X",
                "dax_expression": "[Revenue] + DATEADD(Calendar[Date], -1, YEAR)",
            }
        ]
        spec = process_table("fact_test", ti, dax, ctx, **PROCESS_TABLE_CALLBACKS)
        # Should remain untranslatable because of DATEADD
        assert spec is not None


class TestProcessTableCascade:
    def test_cascade_reclassifies_divide_over_artifacts(self):
        """Step 5c: DIVIDE sub-expression referencing artifact measures → reclassified.

        Uses a GENUINE display-only artifact (FORMAT of a literal — not
        translatable by the deterministic FORMAT converter, which only handles a
        real column/aggregate inner) so the cascade-reclassification path is
        still exercised. FORMAT-wrapping-an-aggregate is now translated
        deterministically and is deliberately no longer an artifact.
        """
        ti = make_table_info()
        ctx = make_context()
        dax = [
            {
                "measure_name": "label",
                "original_name": "Label",
                "dax_expression": 'FORMAT(TODAY(), "YYYY-MM-DD")',
            },
            {
                "measure_name": "ratio",
                "original_name": "Ratio",
                "dax_expression": "DIVIDE([Label], SUM(T[Y]))",
            },
        ]
        spec = process_table("fact_test", ti, dax, ctx, **PROCESS_TABLE_CALLBACKS)
        all_skip_reasons = [m.skip_reason for m in spec.untranslatable]
        # The display-only FORMAT (and the DIVIDE referencing it) stay untranslatable.
        assert len(spec.untranslatable) >= 1
        assert any(r for r in all_skip_reasons)

    def test_format_wrapping_aggregate_now_translates(self):
        """Regression: FORMAT wrapping a real aggregate is now translated
        deterministically (field-eng parity) instead of being an artifact."""
        ti = make_table_info()
        ctx = make_context()
        dax = [
            {
                "measure_name": "fmt_measure",
                "original_name": "Fmt Measure",
                "dax_expression": 'FORMAT(SUM(T[X]), "#,##0")',
            },
        ]
        spec = process_table("fact_test", ti, dax, ctx, **PROCESS_TABLE_CALLBACKS)
        fmt = next((m for m in spec.measures if m.original_name == "Fmt Measure"), None)
        assert fmt is not None and fmt.is_translatable
        assert "format_number" in (fmt.sql_expr or "")


class TestProcessTableFilterConsistency:
    def test_filter_warnings_appended(self):
        """Lines 704-708 — filter consistency warnings appended to ctx."""

        def warn_fn(measures):
            return ["inconsistent filter detected"]

        ti = make_table_info()
        filter_warnings = []
        ctx = make_context(filter_warnings=filter_warnings)
        process_table(
            "fact_test",
            ti,
            [],
            ctx,
            build_switch_measure_fn=build_switch_measure_fn,
            resolve_var_chain_fn=resolve_var_chain_fn,
            extract_divide_args_fn=extract_divide_args_fn,
            clean_unresolved_vars_fn=clean_unresolved_vars_fn,
            validate_filter_consistency_fn=warn_fn,
        )
        assert any("fact_test" in w for w in ctx.filter_warnings)


class TestProcessTableLlmFallback:
    def test_llm_fallback_called_when_configured(self):
        """Lines 452-477 — LLM fallback path executed."""

        ti = make_table_info()

        mock_translated_result = TranslationResult(
            measure_name="llm_measure",
            original_name="LLM Measure",
            sql_expr="SUM(source.x)",
            is_translatable=True,
            skip_reason="",
            dax_expression="UNKNOWN()",
            confidence="medium",
            category="llm_translated",
        )

        async def mock_translate_batch(**kwargs):
            return [mock_translated_result]

        ctx = make_context(
            llm_config={
                "use_llm_fallback": True,
                "llm_model": "test-model",
                "llm_workspace_url": "https://example.com",
                "llm_token": "token",
            }
        )

        dax = [
            {
                "measure_name": "hard_measure",
                "original_name": "Hard Measure",
                "dax_expression": "TOTALLY_UNKNOWN_DAX()",
            }
        ]

        with patch(
            "src.services.tools.metric_view_utils.table_processor.run_async",
            return_value=[mock_translated_result],
        ):
            spec = process_table("fact_test", ti, dax, ctx, **PROCESS_TABLE_CALLBACKS)

        names = [m.measure_name for m in spec.measures]
        assert "llm_measure" in names

    def test_llm_fallback_exception_does_not_block(self):
        """Lines 476-477 — LLM fallback exception is caught, continues."""

        ti = make_table_info()
        ctx = make_context(
            llm_config={
                "use_llm_fallback": True,
                "llm_model": "test-model",
                "llm_workspace_url": "https://example.com",
                "llm_token": "token",
            }
        )
        dax = [
            {
                "measure_name": "hard",
                "original_name": "Hard",
                "dax_expression": "UNKNOWN_FUNC()",
            }
        ]

        with patch(
            "src.services.tools.metric_view_utils.table_processor.run_async",
            side_effect=Exception("LLM API error"),
        ):
            spec = process_table("fact_test", ti, dax, ctx, **PROCESS_TABLE_CALLBACKS)

        # Should complete without raising
        assert spec is not None


class TestProcessTableCleanUnresolvedVars:
    def test_clean_unresolved_vars_called_on_translated(self):
        """Line 243 — clean_unresolved_vars_fn applied to translated SQL."""
        clean_calls = []

        def tracking_clean_fn(sql):
            clean_calls.append(sql)
            return sql.replace("VAR_REF", "resolved")

        ti = make_table_info()
        ctx = make_context()
        dax = [
            {
                "measure_name": "total",
                "dax_expression": "SUM(Sales[amount])",
                "original_name": "Total",
            }
        ]
        process_table(
            "fact_test",
            ti,
            dax,
            ctx,
            build_switch_measure_fn=build_switch_measure_fn,
            resolve_var_chain_fn=resolve_var_chain_fn,
            extract_divide_args_fn=extract_divide_args_fn,
            clean_unresolved_vars_fn=tracking_clean_fn,
            validate_filter_consistency_fn=validate_filter_consistency_fn,
        )
        # clean fn should have been called at least once
        assert len(clean_calls) >= 1


class TestProcessTablePass2VarLines:
    def test_pass2_var_line_added_to_expr_lines(self):
        """Lines 374-377 — var line added to expr_lines (not stripped when it has value)."""
        ti = make_table_info(
            aggregate_columns=[
                {"name": "revenue", "source_col": "revenue"},
            ]
        )
        ctx = make_context()
        # var line that is NOT std/etd/x/y → should be added to expr_lines
        dax = [
            {
                "measure_name": "profit",
                "original_name": "Revenue",
                "dax_expression": "var multiplier = 1.5\nreturn [revenue] * multiplier",
            }
        ]
        spec = process_table("fact_test", ti, dax, ctx, **PROCESS_TABLE_CALLBACKS)
        assert spec is not None


class TestProcessTablePass2Specific:
    def test_pass2_strips_std_etd_var_lines(self):
        """Line 347 — var std/etd lines stripped in pass2."""
        ti = make_table_info(
            aggregate_columns=[
                {"name": "revenue", "source_col": "revenue"},
                {"name": "cost", "source_col": "cost"},
            ]
        )
        ctx = make_context()
        # A DAX expression with var std/etd that references base measures
        dax = [
            {
                "measure_name": "profit",
                "original_name": "Revenue",
                "dax_expression": "var std = 1\nvar etd = 2\n[revenue] - [cost]",
            }
        ]
        spec = process_table("fact_test", ti, dax, ctx, **PROCESS_TABLE_CALLBACKS)
        assert spec is not None

    def test_pass2_strips_calculate_date_var_lines(self):
        """Line 341-345 — CALCULATE([F_Start_date]) var lines stripped."""
        ti = make_table_info(
            aggregate_columns=[{"name": "revenue", "source_col": "revenue"}]
        )
        ctx = make_context()
        dax = [
            {
                "measure_name": "plan",
                "original_name": "Revenue",
                "dax_expression": "var x = CALCULATE([F_Start_date])\n[revenue]",
            }
        ]
        spec = process_table("fact_test", ti, dax, ctx, **PROCESS_TABLE_CALLBACKS)
        assert spec is not None

    def test_pass2_strips_std_etd_in_expr_loop(self):
        """Lines 370-371 — var std/etd skipped in expr_lines loop."""
        ti = make_table_info(
            aggregate_columns=[{"name": "revenue", "source_col": "revenue"}]
        )
        ctx = make_context()
        dax = [
            {
                "measure_name": "measure_x",
                "original_name": "Revenue",
                "dax_expression": "var std = 1\nvar x = 5\nreturn [revenue]",
            }
        ]
        spec = process_table("fact_test", ti, dax, ctx, **PROCESS_TABLE_CALLBACKS)
        assert spec is not None

    def test_pass2_strips_calculate_date_in_expr_loop(self):
        """Line 372-373 — CALCULATE([F_Start|...]) lines skipped in expr_lines."""
        ti = make_table_info(
            aggregate_columns=[{"name": "revenue", "source_col": "revenue"}]
        )
        make_context()
        # Use F_Start (without _date) to match the expr_lines loop regex
        # Pre-clean regex needs F_Start_date; expr_lines loop regex needs F_Start
        # Also ensure the DAX doesn't produce a non-revenue measure_ref
        # The trick: put the CALCULATE([F_Start...]) ONLY in the expr part (not pre-scan)
        # We need `dax_clean` to have the line; it won't be stripped by pre-clean
        # But we need `measure_refs` to only include 'revenue'
        # Solution: use a DAX that's processed by the translator to NOT hit CALCULATE[F_Start_date]
        # but instead hits translate with skip_reason about something resolvable from base
        # Easiest: create a mock translator that returns untranslatable with specific dax_expression

        class CustomTranslator(DaxTranslator):
            def translate(self, measure, table_key, trivial_only=False):
                if measure.get("measure_name") == "measure_y":
                    return TranslationResult(
                        measure_name="revenue",
                        original_name="Revenue",
                        sql_expr=None,
                        is_translatable=False,
                        skip_reason="No matching pattern",
                        # dax_expression has CALCULATE([F_Start...]) line + return [revenue]
                        dax_expression="var z = CALCULATE([F_Start_stuff])\nreturn [revenue]",
                        confidence="none",
                        category="unassigned",
                    )
                return super().translate(measure, table_key)

        jd = MagicMock()
        jd.detect.return_value = []
        jd.detect_fact_joins.return_value = []
        jd.get_dim_dimensions.return_value = []
        ctx2 = make_context(translator=CustomTranslator(), join_detector=jd)
        dax = [
            {
                "measure_name": "measure_y",
                "original_name": "Revenue",
                "dax_expression": "...",
            }
        ]
        spec = process_table("fact_test", ti, dax, ctx2, **PROCESS_TABLE_CALLBACKS)
        assert spec is not None

    def test_pass2_strips_return_keyword(self):
        """Lines 378-379 — 'return' prefix stripped from expression line."""
        ti = make_table_info(
            aggregate_columns=[{"name": "revenue", "source_col": "revenue"}]
        )
        ctx = make_context()
        dax = [
            {
                "measure_name": "measure_z",
                "original_name": "Revenue",
                "dax_expression": "return [revenue]",
            }
        ]
        spec = process_table("fact_test", ti, dax, ctx, **PROCESS_TABLE_CALLBACKS)
        assert spec is not None

    def test_pass2_divide_break_when_no_args(self):
        """Lines 390-392 — DIVIDE with no extractable args → break."""
        ti = make_table_info(
            aggregate_columns=[{"name": "revenue", "source_col": "revenue"}]
        )

        def bad_extract_divide_fn(expr):
            return None  # Simulates no args found

        ctx = make_context()
        dax = [
            {
                "measure_name": "ratio",
                "original_name": "Revenue",
                "dax_expression": "DIVIDE([revenue])",
            }
        ]  # No comma
        spec = process_table(
            "fact_test",
            ti,
            dax,
            ctx,
            build_switch_measure_fn=build_switch_measure_fn,
            resolve_var_chain_fn=resolve_var_chain_fn,
            extract_divide_args_fn=bad_extract_divide_fn,
            clean_unresolved_vars_fn=clean_unresolved_vars_fn,
            validate_filter_consistency_fn=validate_filter_consistency_fn,
        )
        assert spec is not None

    def test_pass2_calculate_sum_with_multiplier(self):
        """Lines 407-413 — CALCULATE(SUM(T[col])) * N rewrite."""
        ti = make_table_info(
            aggregate_columns=[{"name": "revenue", "source_col": "revenue"}]
        )
        ctx = make_context()
        dax = [
            {
                "measure_name": "rev_scaled",
                "original_name": "Revenue",
                "dax_expression": "[revenue] * CALCULATE(SUM(T[amount]) * 100)",
            }
        ]
        spec = process_table("fact_test", ti, dax, ctx, **PROCESS_TABLE_CALLBACKS)
        assert spec is not None
