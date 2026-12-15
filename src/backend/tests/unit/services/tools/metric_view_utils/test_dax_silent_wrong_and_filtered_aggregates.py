"""Silently wrong shapes are gaps, and filtered aggregates translate to FILTER (WHERE).

All DAX here is small and synthetic. A VAR block, a denominator or a foreign table must never
leave only the aggregate of one part; a filter of the rows must reach the SQL.
"""

from __future__ import annotations

import pytest

from src.services.tools.metric_view_utils import dax_whole_call as whole
from src.services.tools.metric_view_utils.dax_translator import DaxTranslator
from src.services.tools.metric_view_utils.measure_arithmetic import _DAX_ONLY
from src.services.tools.metric_view_utils.sql_measure_sanitizer import (
    detect_lost_dax_component,
    rejection_reason,
)

VIEW = "Orders"


def _translate(dax: str, model_tables: set[str] | None = None):
    translator = DaxTranslator({})
    if model_tables is not None:
        translator.set_model_tables(model_tables)
    return translator.translate(
        {"measure_name": "m", "original_name": "M", "dax_expression": dax}, VIEW
    )


# ── whole-call matching ──────────────────────────────────────────────────────


class TestWholeCall:
    def test_plain_call_gives_its_arguments(self):
        assert whole.whole_call_args("SUMX(T, T[a])", "SUMX") == ["T", " T[a]"]

    def test_calculate_wrapper_is_optional(self):
        assert whole.whole_call_args(
            "CALCULATE(SUMX(T, T[a]))", "SUMX", in_calculate=True
        )
        assert whole.whole_call_args("SUMX(T, T[a])", "SUMX", in_calculate=True)

    def test_a_var_block_is_not_a_whole_call(self):
        dax = "VAR x = SUMX(T, T[a]) RETURN x"
        assert whole.whole_call_args(dax, "SUMX", in_calculate=True) is None

    def test_an_operator_after_the_call_is_not_a_whole_call(self):
        assert whole.whole_call_args("SUMX(T, T[a]) / SUM(T[b])", "SUMX") is None

    def test_a_second_argument_of_the_calculate_wrapper_is_not_a_whole_call(self):
        dax = "CALCULATE(SUMX(T, T[a]), T[s] = 1)"
        assert whole.whole_call_args(dax, "SUMX", in_calculate=True) is None

    def test_parentheses_inside_strings_do_not_close_the_call(self):
        args = whole.whole_call_args('SUMX(T, IF(T[s] = ")", 1, 0))', "SUMX")
        assert args is not None and len(args) == 2

    def test_filter_call_parts_accepts_a_spaced_filter(self):
        assert whole.filter_call_parts('FILTER ( T , T[s] = "x" )') == (
            "T",
            'T[s] = "x"',
        )

    def test_filter_call_parts_reads_keepfilters_table_argument(self):
        assert whole.filter_call_parts("FILTER(KEEPFILTERS(T), T[s] = 1)") == (
            "T",
            "T[s] = 1",
        )

    def test_filter_call_parts_rejects_two_calls_glued_together(self):
        assert whole.filter_call_parts("FILTER(T, a) + FILTER(U, b)") is None


# ── the root cause: a SUMX inside a VAR or beside other terms ────────────────


class TestSumxIsNotSearchedInsideAnExpression:
    def test_sumx_with_filter_in_a_var_is_not_a_plain_sum(self):
        dax = (
            "VAR Total = CALCULATE(SUMX(Orders, Orders[Amount]), "
            'FILTER(Orders, Orders[Status] = "Open")) '
            "RETURN Total + Total * 0.1"
        )
        result = _translate(dax)
        assert result.sql_expr is None or "FILTER" in result.sql_expr
        assert result.sql_expr != "SUM(source.Amount)"

    def test_sumx_divided_by_another_sumx_is_not_the_first_term(self):
        result = _translate(
            "SUMX(Orders, Orders[Amount]) / SUMX(Orders, Orders[Units])"
        )
        assert result.sql_expr is None or "Units" in result.sql_expr
        assert result.sql_expr != "SUM(source.Amount)"

    def test_plain_sumx_still_translates(self):
        result = _translate("SUMX(Orders, Orders[Amount])")
        assert result.sql_expr == "SUM(source.Amount)"

    def test_sumx_filter_with_a_denominator_is_not_the_filtered_numerator(self):
        dax = 'SUMX(FILTER(Orders, Orders[Status] = "Won"), Orders[Amount]) / SUM(Orders[Units])'
        result = _translate(dax)
        assert result.sql_expr is None or "Units" in result.sql_expr
        assert (
            result.sql_expr != "SUM(source.Amount) FILTER (WHERE source.Status = 'Won')"
        )


# ── filtered aggregates of the view's own table ──────────────────────────────


class TestFilteredAggregates:
    def test_calculate_sum_with_filter_function_is_a_filter_of_the_rows(self):
        result = _translate(
            'CALCULATE(SUM(Orders[Amount]), FILTER(Orders, Orders[Status] = "Won"))'
        )
        assert result.is_translatable
        assert (
            result.sql_expr == "SUM(source.Amount) FILTER (WHERE source.Status = 'Won')"
        )

    def test_calculate_sumx_over_the_same_table_with_filter(self):
        result = _translate(
            'CALCULATE(SUMX(Orders, Orders[Amount]), FILTER(Orders, Orders[Status] = "Won"))'
        )
        assert (
            result.sql_expr == "SUM(source.Amount) FILTER (WHERE source.Status = 'Won')"
        )

    def test_calculate_count_with_filter_function(self):
        result = _translate(
            'CALCULATE(COUNT(Orders[Id]), FILTER(Orders, Orders[Status] = "Open"))'
        )
        assert (
            result.sql_expr == "COUNT(source.Id) FILTER (WHERE source.Status = 'Open')"
        )

    def test_countax_over_a_filter_counts_the_filtered_rows(self):
        result = _translate(
            'COUNTAX(FILTER(Orders, Orders[Status] = "Won"), Orders[Id])'
        )
        assert (
            result.sql_expr == "COUNT(source.Id) FILTER (WHERE source.Status = 'Won')"
        )

    def test_countax_with_true_counts_all_rows(self):
        assert _translate("COUNTAX(Orders, TRUE())").sql_expr == "COUNT(*)"

    def test_countx_with_true_over_a_filter_counts_the_filtered_rows(self):
        result = _translate('COUNTX(FILTER(Orders, Orders[Status] = "Won"), TRUE())')
        assert result.sql_expr == "COUNT(*) FILTER (WHERE source.Status = 'Won')"

    def test_plain_predicate_argument_is_a_filter(self):
        result = _translate('CALCULATE(SUM(Orders[Amount]), Orders[Status] = "Won")')
        assert (
            result.sql_expr
            == "SUM(CASE WHEN source.Status = 'Won' THEN source.Amount END)"
        )

    def test_context_removal_stays_a_gap(self):
        result = _translate("CALCULATE(SUM(Orders[Amount]), ALL(Orders))")
        assert not result.is_translatable

    def test_filter_on_another_table_stays_a_gap(self):
        result = _translate(
            'CALCULATE(SUM(Orders[Amount]), FILTER(Customers, Customers[Region] = "EU"))'
        )
        assert not result.is_translatable

    def test_sumx_over_another_table_stays_a_gap(self):
        result = _translate(
            'CALCULATE(SUMX(Customers, Orders[Amount]), FILTER(Orders, Orders[Status] = "Won"))'
        )
        assert not result.is_translatable

    def test_unreadable_condition_stays_a_gap(self):
        result = _translate(
            "CALCULATE(SUM(Orders[Amount]), FILTER(Orders, Orders[Day] > TODAY()))"
        )
        assert not result.is_translatable


# ── a foreign table is a gap, not a term of the view ─────────────────────────


class TestForeignTableReference:
    def test_reference_to_a_table_outside_the_model_is_a_gap(self):
        dax = "SUM(Orders[Amount]) * (1 + Adjustment[Value] / 100)"
        result = _translate(dax, model_tables={"Orders", "Customers"})
        assert not result.is_translatable
        assert "Adjustment" in result.skip_reason

    def test_reference_within_the_model_is_not_judged(self):
        result = _translate("SUM(Orders[Amount])", model_tables={"Orders", "Customers"})
        assert result.sql_expr == "SUM(source.Amount)"

    def test_without_known_model_tables_nothing_is_judged(self):
        result = _translate("SUM(Orders[Amount]) + SUM(Other[x])")
        assert "Other" not in (result.skip_reason or "")


# ── the guards of sql_measure_sanitizer ──────────────────────────────────────


class TestFilterDroppedGuard:
    def test_condition_in_dax_and_none_in_sql_is_rejected(self):
        dax = 'CALCULATE(SUM(Orders[Amount]), Orders[Status] = "Won")'
        assert detect_lost_dax_component(dax, "SUM(source.Amount)")

    def test_condition_in_dax_and_a_case_in_sql_is_accepted(self):
        dax = 'CALCULATE(SUM(Orders[Amount]), Orders[Status] = "Won")'
        sql = "SUM(CASE WHEN source.Status = 'Won' THEN source.Amount END)"
        assert detect_lost_dax_component(dax, sql) is None

    def test_filter_function_and_no_condition_in_sql_is_rejected(self):
        dax = 'SUMX(FILTER(Orders, Orders[Status] = "Won"), Orders[Amount])'
        assert detect_lost_dax_component(dax, "SUM(source.Amount)")

    def test_context_removal_alone_is_not_a_row_predicate(self):
        dax = "CALCULATE(SUM(Orders[Amount]), ALL(Orders))"
        reason = detect_lost_dax_component(dax, "SUM(source.Amount)")
        assert reason is not None and "context" in reason  # the existing ALL guard

    def test_period_function_is_left_to_the_time_intelligence_guard(self):
        dax = "CALCULATE(SUM(Orders[Amount]), PREVIOUSMONTH(Calendar[Date]))"
        reason = detect_lost_dax_component(dax, "SUM(source.Amount)")
        assert reason is None or "time intelligence" in reason or "prior-year" in reason

    def test_windowed_measure_is_not_judged_by_the_predicate_check(self):
        dax = 'CALCULATE(SUM(Orders[Amount]), Orders[Status] = "Won")'
        assert (
            detect_lost_dax_component(dax, "SUM(source.Amount)", windowed=True) is None
        )


class TestIteratorOverBareReferenceGuard:
    def test_average_over_a_bare_measure_is_rejected(self):
        dax = "AVERAGEX(Orders, [Revenue Won])"
        reason = detect_lost_dax_component(
            dax, "AVG(source.Amount) FILTER (WHERE source.Status = 'Won')"
        )
        assert reason and "bare" in reason

    def test_sumx_over_a_qualified_column_is_not_judged(self):
        assert (
            detect_lost_dax_component(
                "SUMX(Orders, Orders[Amount])", "SUM(source.Amount)"
            )
            is None
        )

    def test_a_bare_name_in_a_filter_is_not_judged(self):
        dax = 'SUMX(FILTER(Orders, [Status] = "Won"), Orders[Amount])'
        assert (
            detect_lost_dax_component(
                dax, "SUM(source.Amount) FILTER (WHERE source.Status = 'Won')"
            )
            is None
        )

    def test_rejection_reason_applies_the_guard_to_any_sql(self):
        assert rejection_reason("AVERAGEX(Orders, [Revenue Won])", "AVG(source.Amount)")


class TestDaxOnlyFunctionsAreNotShippedAsSql:
    @pytest.mark.parametrize(
        "text", ["FILTER(Orders, x)", "COUNTROWS(Orders)", "ALL(Orders)"]
    )
    def test_leftover_table_function_is_dax(self, text):
        assert _DAX_ONLY.search(f"MEASURE(a) + {text}")
