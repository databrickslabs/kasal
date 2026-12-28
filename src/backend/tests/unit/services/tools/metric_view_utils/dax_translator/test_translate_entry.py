"""DaxTranslator entry points: construction, translate/translate_expression dispatch, quick rejects and static helpers."""

from src.services.tools.metric_view_utils.dax_translator import DaxTranslator


class TestTranslateFallthrough:
    def test_no_pattern_match_returns_result(self, translator):
        """Hit line 90 — the final return block when no pattern matches."""
        result = translator.translate(
            {
                "measure_name": "weird",
                "dax_expression": "USERELATIONSHIP(x,y,z,w) weird stuff",
            },
            "fact_test",
        )
        assert result.is_translatable is False

    def test_window_spec_returned_for_sameperiodlastyear(self, translator):
        """Lines 71-87 — window spec path."""
        dax = 'CALCULATE(SUMX(FILTER(Sales, Sales[Type]="A"), Sales[Amount]), SAMEPERIODLASTYEAR(Calendar[Date]))'
        result = translator.translate(
            {"measure_name": "py", "dax_expression": dax, "original_name": "PY"},
            "fact_test",
        )
        assert result.window_spec is not None
        assert result.skip_reason == ""

    def test_original_name_used_for_snake(self, translator):
        result = translator.translate(
            {
                "measure_name": "x",
                "dax_expression": "SUM(T[Val])",
                "original_name": "My Value",
            },
            "fact_test",
        )
        assert result.measure_name == "my_value"


class TestTranslateExpression:
    def test_simple_table_col_ref(self, translator):
        """Line 111-113 — fallback table[col] reference."""
        result = translator.translate_expression("T[Amount]", "fact_test")
        assert result == "SUM(source.Amount)"

    def test_returns_none_for_unknown(self, translator):
        result = translator.translate_expression(
            "COMPLETELY_UNKNOWN_FUNC()", "fact_test"
        )
        assert result is None

    def test_sum_sub_expression(self, translator):
        result = translator.translate_expression("SUM(T[Revenue])", "fact_test")
        assert result is not None
        assert "SUM" in result

    def test_sumx_sub_expression(self, translator):
        result = translator.translate_expression("SUMX(T, T[Revenue])", "fact_test")
        assert result is not None


class TestMatchQuickReject:
    def test_format_with_agg_passes_through(self, translator):
        """Line 130-132 — FORMAT wraps aggregation → let through."""
        result = translator.translate(
            {
                "measure_name": "m",
                "dax_expression": 'FORMAT(SUM(T[A]), "#,##0")',
                "original_name": "m",
            },
            "fact_test",
        )
        # Should not be rejected by FORMAT quick-reject (will be caught by another pattern or fallthrough)
        assert (
            "FORMAT" not in (result.skip_reason or "").upper() or result.is_translatable
        )

    def test_color_measure_with_agg_passes(self, translator):
        """Lines 137-141 — Color + aggregation → let through."""
        result = translator.translate(
            {
                "measure_name": "Sales_Color",
                "dax_expression": 'IF(SUM(T[A]) > 0, "green", "red")',
                "original_name": "Sales_Color",
            },
            "fact_test",
        )
        assert "Color" not in (result.skip_reason or "")

    def test_color_measure_with_measure_ref_passes(self, translator):
        """Lines 138-141 — Color + measure refs → let through."""
        result = translator.translate(
            {
                "measure_name": "KPI_Color",
                "dax_expression": "[Revenue] / [Cost]",
                "original_name": "KPI_Color",
            },
            "fact_test",
        )
        assert "Color" not in (result.skip_reason or "")

    def test_isblank_with_sumx_passes(self, translator):
        """Line 143 — ISBLANK+BLANK but with SUMX → let through."""
        result = translator.translate(
            {
                "measure_name": "g",
                "dax_expression": "SUMX(T, IF(ISBLANK(T[A]), BLANK(), T[A]))",
                "original_name": "g",
            },
            "fact_test",
        )
        # Should NOT be rejected by ISBLANK quick-reject
        assert "ISBLANK+BLANK" not in (result.skip_reason or "")

    def test_isfiltered_rejected(self, translator):
        """Line 151 — ISFILTERED."""
        result = translator.translate(
            {
                "measure_name": "f",
                "dax_expression": "IF(ISFILTERED(T[X]), 1, 0)",
                "original_name": "f",
            },
            "fact_test",
        )
        assert result.is_translatable is False
        assert "ISFILTERED" in result.skip_reason

    def test_selectedvalue_only_rejected(self, translator):
        """Line 154-155 — SELECTEDVALUE without SWITCH."""
        result = translator.translate(
            {
                "measure_name": "s",
                "dax_expression": "SELECTEDVALUE(T[Col])",
                "original_name": "s",
            },
            "fact_test",
        )
        assert result.is_translatable is False
        assert "SELECTEDVALUE" in result.skip_reason

    def test_blank_only_rejected(self, translator):
        """Line 148-149 — BLANK() placeholder."""
        result = translator.translate(
            {"measure_name": "b", "dax_expression": "BLANK()", "original_name": "b"},
            "fact_test",
        )
        assert result.is_translatable is False

    def test_not_available_rejected(self, translator):
        """Line 145 — 'Not available'."""
        result = translator.translate(
            {
                "measure_name": "n",
                "dax_expression": "Not available",
                "original_name": "n",
            },
            "fact_test",
        )
        assert result.is_translatable is False


class TestStaticHelpers:
    def test_strip_var_block_removes_comments(self):
        dax = "// comment\nSUM(T[A])\n// another"
        result = DaxTranslator._strip_var_block(dax)
        assert "//" not in result
        assert "SUM" in result

    def test_strip_return_removes_trailing_return(self):
        result = DaxTranslator._strip_return("SOME_EXPR\nreturn")
        assert "return" not in result.lower()

    def test_strip_bare_calculate_nested(self):
        """Lines 941-957 — strips nested CALCULATE wrappers."""
        result = DaxTranslator._strip_bare_calculate("CALCULATE(SUM(T[A]))")
        assert "CALCULATE" not in result
        assert "SUM(T[A])" in result


class TestSetFactJoins:
    def test_set_fact_joins(self, translator):
        """Line 57 — set_fact_joins."""
        joins = [{"name": "budget_fact"}]
        translator.set_fact_joins(joins)
        assert translator._fact_joins == joins


class TestDaxTranslatorInit:
    def test_full_config_init(self):
        cfg = {
            "filter_sets": {"FS": ["a"]},
            "column_overrides": {},
            "fact_join_map": {},
            "measure_resolutions": {},
            "dim_alias_map": {"T": "t"},
            "cwc_filter_column": "cat_col",
        }
        t = DaxTranslator(config=cfg)
        assert t._cwc_filter_column == "cat_col"
        assert t._dim_alias_map == {"T": "t"}

    def test_empty_config(self):
        t = DaxTranslator(config={})
        assert t.filter_sets == {}

    def test_none_config(self):
        t = DaxTranslator(config=None)
        assert t._measure_resolutions == {}
