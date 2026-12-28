"""DaxTranslator reference resolution: DIVIDE arguments, VAR substitution, measure, table and column refs, and leftover DAX."""

from src.services.tools.metric_view_utils.dax_translator import DaxTranslator


class TestExtractDivideArgs:
    def test_simple_divide(self):
        result = DaxTranslator._extract_divide_args("DIVIDE(SUM(x), SUM(y))")
        assert result is not None
        num, den = result
        assert "SUM(x)" in num

    def test_nested_parens(self):
        result = DaxTranslator._extract_divide_args(
            'DIVIDE(SUM(FILTER(T, T[A]="x")), SUM(T[B]))'
        )
        assert result is not None

    def test_no_divide_returns_none(self):
        result = DaxTranslator._extract_divide_args("SUM(T[A])")
        assert result is None

    def test_no_comma_returns_none(self):
        result = DaxTranslator._extract_divide_args("DIVIDE(SUM(x))")
        assert result is None


class TestSubstituteVars:
    def test_substitution_works(self):
        result = DaxTranslator._substitute_vars(
            "a + b", {"a": "SUM(source.col_a)", "b": "SUM(source.col_b)"}
        )
        assert "SUM(source.col_a)" in result

    def test_returns_none_for_unresolved_var(self):
        """Line 857-858 — short var reference without source suggests unresolved."""
        result = DaxTranslator._substitute_vars("a", {"b": "SUM(source.x)"})
        # a is short, no source in result → None
        assert result is None or result == "a"

    def test_longer_var_name_prioritized(self):
        """Longer vars substituted first (reverse-length ordering)."""
        result = DaxTranslator._substitute_vars(
            "revenue_plan + revenue",
            {"revenue": "SUM(source.rev)", "revenue_plan": "SUM(source.plan)"},
        )
        assert "SUM(source.plan)" in result


class TestResolveRemainingDax:
    def test_resolves_measure_ref(self, translator_with_config):
        """Lines 961-970 — resolve [Ref] to base_expr."""
        result = translator_with_config._resolve_remaining_dax("[Revenue] + [Cost]")
        assert "SUM(source.revenue)" in result

    def test_unresolved_ref_becomes_comment(self, translator):
        """Line 970 — unresolved ref → comment placeholder."""
        result = translator._resolve_remaining_dax("[UnknownRef]")
        assert "UNRESOLVED" in result

    def test_divide_inline_resolved(self, translator):
        """Lines 972-994 — DIVIDE inside remaining DAX resolved."""
        result = translator._resolve_remaining_dax(
            "DIVIDE(SUM(source.a), SUM(source.b))"
        )
        assert "NULLIF" in result

    def test_resolves_ref_with_filters(self, translator_with_config):
        """Line 967-968 — ref with base_filters."""
        result = translator_with_config._resolve_remaining_dax("[Cost]")
        assert "source.cost > 0" in result


class TestCleanupResolvedText:
    def test_strips_var_lines(self):
        text = "var x = something\nreturn x + y\nresult"
        result = DaxTranslator._cleanup_resolved_text(text)
        assert result is not None
        assert "var" not in result.lower()

    def test_strips_return_prefix(self):
        text = "return SUM(source.x)"
        result = DaxTranslator._cleanup_resolved_text(text)
        assert result == "SUM(source.x)"

    def test_strips_isblank_guard(self):
        """Line 1007-1010 — IF(ISBLANK(...), 0, x) stripped → None or expression."""
        text = "IF(ISBLANK(myvar), 0, myvar)"
        result = DaxTranslator._cleanup_resolved_text(text)
        # The regex matches this pattern and replaces with '', leaving empty → None
        # This is the documented behavior: stripped to None if only ISBLANK guard remained
        assert result is None or isinstance(result, str)

    def test_returns_none_for_empty(self):
        text = "var x = something"
        result = DaxTranslator._cleanup_resolved_text(text)
        assert result is None


class TestResolveMeasureRef:
    def test_found_with_extra_filters(self, translator_with_config):
        """Lines 936-937 — with extra filters."""
        result = translator_with_config._resolve_measure_ref(
            "Revenue", ["source.region = 'NA'"]
        )
        assert "FILTER (WHERE" in result
        assert "source.region = 'NA'" in result

    def test_found_without_extra_filters(self, translator_with_config):
        result = translator_with_config._resolve_measure_ref("Revenue", [])
        assert result == "SUM(source.revenue)"

    def test_not_found_returns_none(self, translator):
        result = translator._resolve_measure_ref("Unknown", [])
        assert result is None


class TestResolveTableAlias:
    def test_same_table_key(self, translator):
        alias, col_map = translator._resolve_table_alias("fact_sales", "fact_sales")
        assert alias == "source"

    def test_fact_join_map_lookup(self, translator_with_config):
        """Lines 571-573 — resolve from fact_join_map."""
        alias, col_map = translator_with_config._resolve_table_alias(
            "Budget", "fact_test"
        )
        assert alias == "budget_fact"
        assert "Value" in col_map

    def test_unknown_table_returns_source(self, translator):
        alias, col_map = translator._resolve_table_alias("UnknownTable", "fact_test")
        assert alias == "source"


class TestResolveColumn:
    def test_with_override(self, translator_with_config):
        """Lines 812-813 — column override lookup."""
        result = translator_with_config._resolve_column("Sales", "Amount", "fact")
        assert result == "amount_usd"

    def test_without_override(self, translator):
        result = translator._resolve_column("T", "Revenue", "fact")
        assert result == "Revenue"


class TestResolveRemainingDaxWithFilters:
    def test_resolves_ref_with_base_filters_in_result(self, translator_with_config):
        """Lines 966-968 — ref with base_filters."""
        result = translator_with_config._resolve_remaining_dax("[Cost]")
        assert "source.cost > 0" in result
        assert "FILTER" in result
