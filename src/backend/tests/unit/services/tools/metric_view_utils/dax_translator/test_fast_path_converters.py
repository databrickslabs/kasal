"""DaxTranslator fast-path converters: deterministic scalars, simple aggregates and CALCULATE equality filters."""

import pytest

from src.services.tools.metric_view_utils.dax_translator import DaxTranslator


class TestDeterministicScalarConverters:
    """Deterministic scalar/date converters (field-eng parity).

    These translate cheap, high-frequency DAX functions to Spark SQL WITHOUT an
    LLM call — cheaper + reproducible. All run in the trivial fast-path
    (trivial_only=True) so they fire even in llm_first mode before any LLM.
    """

    def _sql(self, translator, dax, trivial_only=True):
        r = translator.translate(
            {"measure_name": "m", "original_name": "M", "dax_expression": dax},
            "fact",
            trivial_only=trivial_only,
        )
        return r

    # ── date parts ──
    @pytest.mark.parametrize(
        "dax,expected",
        [
            ("YEAR(Dates[D])", "year(source.D)"),
            ("MONTH(Dates[D])", "month(source.D)"),
            ("DAY(Dates[D])", "day(source.D)"),
            ("QUARTER(Dates[D])", "quarter(source.D)"),
            ("HOUR(Dates[D])", "hour(source.D)"),
            ("MINUTE(Dates[D])", "minute(source.D)"),
            ("SECOND(Dates[D])", "second(source.D)"),
            ("WEEKNUM(Dates[D])", "weekofyear(source.D)"),
        ],
    )
    def test_date_parts(self, translator, dax, expected):
        r = self._sql(translator, dax)
        assert r.is_translatable and r.sql_expr == expected

    # ── DATEDIFF per interval ──
    @pytest.mark.parametrize(
        "interval,expected",
        [
            ("DAY", "datediff(source.E, source.S)"),
            ("WEEK", "floor(datediff(source.E, source.S) / 7)"),
            ("MONTH", "floor(months_between(source.E, source.S))"),
            ("QUARTER", "floor(months_between(source.E, source.S) / 3)"),
            ("YEAR", "floor(months_between(source.E, source.S) / 12)"),
            (
                "HOUR",
                "floor((unix_timestamp(source.E) - unix_timestamp(source.S)) / 3600)",
            ),
            ("SECOND", "(unix_timestamp(source.E) - unix_timestamp(source.S))"),
        ],
    )
    def test_datediff_intervals(self, translator, interval, expected):
        r = self._sql(translator, f"DATEDIFF(Dates[S], Dates[E], {interval})")
        assert r.is_translatable and r.sql_expr == expected

    # ── RANKX ──
    def test_rankx_desc_dense(self, translator):
        r = self._sql(translator, "RANKX(ALL(P), SUM(Sales[Amt]), , DESC, Dense)")
        assert r.sql_expr == "dense_rank() OVER (ORDER BY SUM(source.Amt) DESC)"

    def test_rankx_asc_skip_defaults(self, translator):
        # bare column expr, ASC + Skip (Skip → rank())
        r = self._sql(translator, "RANKX(ALL(P), Products[Sales], , ASC, Skip)")
        assert r.sql_expr == "rank() OVER (ORDER BY source.Sales ASC)"

    # ── EDATE / EOMONTH ──
    def test_edate(self, translator):
        r = self._sql(translator, "EDATE(Dates[D], 3)")
        assert r.sql_expr == "add_months(source.D, 3)"

    def test_eomonth(self, translator):
        r = self._sql(translator, "EOMONTH(Dates[D], 0)")
        assert r.sql_expr == "last_day(add_months(source.D, 0))"

    # ── FIRSTNONBLANK / LASTNONBLANK ──
    def test_firstnonblank_is_min(self, translator):
        r = self._sql(translator, "FIRSTNONBLANK(Dates[D], 1)")
        assert r.sql_expr == "MIN(source.D)"

    def test_lastnonblank_is_max(self, translator):
        r = self._sql(translator, "LASTNONBLANK(Dates[D], 1)")
        assert r.sql_expr == "MAX(source.D)"

    # ── FORMAT string map ──
    def test_format_date_on_bare_column_no_sum(self, translator):
        # A date column must NOT be SUM-wrapped.
        r = self._sql(translator, 'FORMAT(Dates[D], "MMM YYYY")')
        assert r.sql_expr == "date_format(source.D, 'MMM yyyy')"

    def test_format_number_on_aggregate(self, translator):
        r = self._sql(translator, 'FORMAT(SUM(Sales[Amt]), "#,##0.00")')
        assert r.sql_expr == "format_number(SUM(source.Amt), 2)"

    def test_format_percent(self, translator):
        r = self._sql(translator, 'FORMAT(Sales[Ratio], "0.0%")')
        assert r.sql_expr == "CONCAT(format_number(source.Ratio * 100, 1), '%')"

    def test_format_currency(self, translator):
        r = self._sql(translator, 'FORMAT(SUM(Sales[Amt]), "$#,##0.00")')
        assert r.sql_expr == "CONCAT('$', format_number(SUM(source.Amt), 2))"

    def test_format_unknown_code_passes_inner_through(self, translator):
        # Unknown format must not lose the measure — return the value unformatted
        # (bare column resolves to source.<col> in scalar context, no SUM wrap).
        r = self._sql(translator, 'FORMAT(Sales[X], "@@weird@@")')
        assert r.is_translatable and r.sql_expr == "source.X"

    # ── determinism: fast-path, no LLM ──
    def test_converters_fire_in_trivial_fast_path(self, translator):
        # trivial_only=True means the LLM path is NOT consulted; a translatable
        # result proves the converter handled it deterministically.
        for dax in [
            "YEAR(Dates[D])",
            "DATEDIFF(Dates[S], Dates[E], DAY)",
            "RANKX(ALL(P), SUM(Sales[Amt]), , DESC)",
            'FORMAT(SUM(Sales[Amt]), "#,##0")',
        ]:
            r = self._sql(translator, dax, trivial_only=True)
            assert r.is_translatable, f"{dax} should translate in fast-path"

    def test_same_input_same_output(self, translator):
        dax = "RANKX(ALL(P), SUM(Sales[Amt]), , DESC, Dense)"
        assert (
            self._sql(translator, dax).sql_expr == self._sql(translator, dax).sql_expr
        )


class TestSimpleAggConverters:
    """AVERAGE/COUNT/MIN/MAX/DISTINCTCOUNT/COUNTROWS handled deterministically (no LLM)."""

    def _sql(self, translator, dax):
        r = translator.translate(
            {"measure_name": "m", "dax_expression": dax, "original_name": "M"},
            "factsales",
        )
        return r.sql_expr if r.is_translatable else None

    def test_average(self, translator):
        assert self._sql(translator, "AVERAGE(factsales[price])") == "AVG(source.price)"

    def test_count(self, translator):
        assert self._sql(translator, "COUNT(factsales[id])") == "COUNT(source.id)"

    def test_min_max(self, translator):
        assert self._sql(translator, "MIN(factsales[amount])") == "MIN(source.amount)"
        assert self._sql(translator, "MAX(factsales[amount])") == "MAX(source.amount)"

    def test_distinctcount(self, translator):
        assert (
            self._sql(translator, "DISTINCTCOUNT(factsales[customer_id])")
            == "COUNT(DISTINCT source.customer_id)"
        )

    def test_countrows(self, translator):
        assert self._sql(translator, "COUNTROWS(factsales)") == "COUNT(*)"

    def test_calculate_wrapped_agg(self, translator):
        assert (
            self._sql(translator, "CALCULATE(AVERAGE(factsales[price]))")
            == "AVG(source.price)"
        )


class TestCalculateEqualityFilter:
    """CALCULATE(SUM(t[c]), t[dim]=value) → conditional aggregation, deterministic."""

    def _sql(self, translator, dax):
        r = translator.translate(
            {"measure_name": "m", "dax_expression": dax, "original_name": "M"},
            "factsales",
        )
        return r.sql_expr if r.is_translatable else None

    def test_string_equality(self, translator):
        # String literals emit single-quoted + escaped (Spark SQL literals use ',
        # and SEC #1 requires escaping DAX-sourced values), not the old "EU" swap.
        assert (
            self._sql(
                translator, 'CALCULATE(SUM(factsales[amount]), factsales[region]="EU")'
            )
            == "SUM(CASE WHEN source.region = 'EU' THEN source.amount END)"
        )

    def test_string_equality_escapes_quote(self, translator):
        # SEC #1: a value with an embedded single quote must be escaped, not broken out.
        out = self._sql(
            translator, 'CALCULATE(SUM(factsales[amount]), factsales[region]="a\'b")'
        )
        assert "'a\\'b'" in out

    def test_numeric_equality(self, translator):
        assert (
            self._sql(
                translator, "CALCULATE(SUM(factsales[amount]), factsales[year]=2026)"
            )
            == "SUM(CASE WHEN source.year = 2026 THEN source.amount END)"
        )

    def test_boolean_true(self, translator):
        assert (
            self._sql(
                translator,
                "CALCULATE(SUM(factsales[amount]), factsales[active]=TRUE())",
            )
            == "SUM(CASE WHEN source.active = TRUE THEN source.amount END)"
        )

    def test_filter_form_not_matched_here(self, translator):
        # A FILTER()-based CALCULATE must NOT be caught by the simple equality matcher.
        translator.translate(
            {
                "measure_name": "m",
                "dax_expression": "CALCULATE(SUM(factsales[amount]), FILTER(ALL(factsales), factsales[qty]>10))",
                "original_name": "M",
            },
            "factsales",
        )
        # It's fine if another pattern handles it, but the equality matcher itself returns None.
        assert (
            translator._match_calculate_equality_filter(
                "CALCULATE(SUM(factsales[amount]), FILTER(ALL(factsales), factsales[qty]>10))",
                "M",
            )
            is None
        )


class TestPromotedFastPathConverters:
    """Verified bread-and-butter converters promoted into _TRIVIAL_FAST_PATH.

    These run deterministically in llm_first mode (trivial_only=True) instead of
    burning an LLM call. userelationship / selectedvalue_switch / sameperiodlastyear
    are deliberately NOT promoted.
    """

    @pytest.fixture
    def tr(self):
        return DaxTranslator(
            config={
                "measure_resolutions": {
                    "Revenue": {"base_expr": "SUM(source.revenue)", "base_filters": []},
                    "Total": {"base_expr": "SUM(source.total)", "base_filters": []},
                }
            }
        )

    def _sql(self, tr, dax):
        return tr.translate(
            {"measure_name": "m", "original_name": "M", "dax_expression": dax},
            "fact",
            trivial_only=True,
        )

    def test_divide_ansi_safe_in_fast_path(self, tr):
        r = self._sql(tr, "DIVIDE(SUM(Sales[Actual]), SUM(Sales[Target]))")
        assert r.is_translatable
        assert r.sql_expr == "SUM(source.Actual) / NULLIF(SUM(source.Target), 0)"

    def test_sumx_filter_in_fast_path(self, tr):
        r = self._sql(tr, 'SUMX(FILTER(Sales, Sales[R]="EU"), Sales[Amount])')
        assert r.is_translatable and "SUM(source.Amount) FILTER (WHERE" in r.sql_expr

    def test_countx_filter_in_fast_path(self, tr):
        r = self._sql(tr, "COUNTX(FILTER(Sales, Sales[Active]=1), Sales[ID])")
        assert (
            r.is_translatable
            and "COUNT(source.ID) FILTER (WHERE source.Active = 1)" == r.sql_expr
        )

    def test_averagex_filter_in_fast_path(self, tr):
        r = self._sql(tr, 'AVERAGEX(FILTER(Sales, Sales[R]="EU"), Sales[Amount])')
        assert r.is_translatable and r.sql_expr.startswith(
            "AVG(source.Amount) FILTER (WHERE"
        )

    def test_calculate_measure_ref_in_fast_path(self, tr):
        r = self._sql(tr, 'CALCULATE([Revenue], Sales[R]="EU")')
        assert (
            r.is_translatable
            and "SUM(source.revenue) FILTER (WHERE source.R = 'EU')" == r.sql_expr
        )

    def test_divide_calculate_measure_ref_in_fast_path(self, tr):
        r = self._sql(tr, "DIVIDE(CALCULATE([Revenue], Sales[X]=1), [Total])")
        assert (
            r.is_translatable
            and "NULLIF" in r.sql_expr
            and "source.revenue" in r.sql_expr
        )

    # ── negative guards: NOT promoted ──
    def test_userelationship_not_promoted(self, tr):
        # Drops alt-relationship join semantics deterministically → stays LLM-routed.
        r = self._sql(
            tr,
            "CALCULATE(SUM(Sales[Amt]), USERELATIONSHIP(Sales[ShipDate], Calendar[Date]))",
        )
        assert r.is_translatable is False

    def test_selectedvalue_switch_not_promoted(self, tr):
        r = self._sql(tr, "SWITCH(SELECTEDVALUE(P[X]), 1, [A], 2, [B])")
        assert r.is_translatable is False

    def test_reproducible(self, tr):
        dax = "DIVIDE(SUM(Sales[Actual]), SUM(Sales[Target]))"
        assert self._sql(tr, dax).sql_expr == self._sql(tr, dax).sql_expr
