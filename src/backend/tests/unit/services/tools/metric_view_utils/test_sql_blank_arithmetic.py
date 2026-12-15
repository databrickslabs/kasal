"""A sum or difference of aggregates adds the way DAX does: a blank operand counts as 0.

DAX: ``BLANK - BLANK`` is BLANK, ``BLANK + 5`` is 5, a BLANK factor gives BLANK, and division
is ``sql_division``'s. All names are invented.
"""

import pytest

from src.services.tools.metric_view_utils.dax_llm_fallback import _apply_parsed
from src.services.tools.metric_view_utils.data_classes import TranslationResult
from src.services.tools.metric_view_utils.measure_arithmetic import _blank_as_zero
from src.services.tools.metric_view_utils.sql_blank_arithmetic import (
    blank_as_zero_sums,
)
from src.services.tools.metric_view_utils.sql_division import unguarded_divisions
from src.services.tools.metric_view_utils.sql_measure_sanitizer import (
    rejection_reason,
    sanitize_measure_sql,
)

A = "SUM(source.amount) FILTER (WHERE source.kind = 'A')"
B = "SUM(source.amount) FILTER (WHERE source.kind = 'B')"
NET_DAX = (
    'VAR a = CALCULATE(SUMX(FILTER(Sales, Sales[kind]="A"), Sales[amount])) '
    'VAR b = CALCULATE(SUMX(FILTER(Sales, Sales[kind]="B"), Sales[amount])) '
    "RETURN a - b"
)


class TestChains:
    def test_difference_of_two_filtered_aggregates(self):
        assert blank_as_zero_sums(f"{A} - {B}") == (
            f"CASE WHEN COALESCE({A}, {B}) IS NOT NULL "
            f"THEN (COALESCE({A}, 0) - COALESCE({B}, 0)) END"
        )

    def test_parenthesised_terms_and_three_operands(self):
        sql = blank_as_zero_sums(f"({A}) - ({B}) + SUM(source.fee)")
        assert sql == (
            f"CASE WHEN COALESCE(({A}), ({B}), SUM(source.fee)) IS NOT NULL "
            f"THEN (COALESCE(({A}), 0) - COALESCE(({B}), 0) "
            "+ COALESCE(SUM(source.fee), 0)) END"
        )

    def test_a_leading_minus_is_kept(self):
        assert blank_as_zero_sums("-SUM(source.a) + SUM(source.b)") == (
            "CASE WHEN COALESCE(SUM(source.a), SUM(source.b)) IS NOT NULL "
            "THEN (-COALESCE(SUM(source.a), 0) + COALESCE(SUM(source.b), 0)) END"
        )

    def test_measure_references_keep_the_form_they_had(self):
        assert blank_as_zero_sums("MEASURE(a) - MEASURE(b)") == (
            "CASE WHEN COALESCE(MEASURE(a), MEASURE(b)) IS NOT NULL "
            "THEN (COALESCE(MEASURE(a), 0) - COALESCE(MEASURE(b), 0)) END"
        )
        assert blank_as_zero_sums("(MEASURE(a) + MEASURE(b)) * 100") == (
            "CASE WHEN COALESCE(MEASURE(a), MEASURE(b)) IS NOT NULL "
            "THEN (COALESCE(MEASURE(a), 0) + COALESCE(MEASURE(b), 0)) * 100 END"
        )

    def test_a_number_is_never_blank_so_the_sum_is_not(self):
        # DAX: BLANK + 5 is 5.
        assert blank_as_zero_sums("SUM(source.a) + 5") == "(COALESCE(SUM(source.a), 0) + 5)"
        assert blank_as_zero_sums("1 - MEASURE(x)") == "(1 - COALESCE(MEASURE(x), 0))"

    def test_a_sign_inside_a_string_or_a_filter_is_not_an_operator(self):
        term = "SUM(source.a) FILTER (WHERE source.k = 'a - b' AND source.n > -1)"
        assert blank_as_zero_sums(f"{term} - SUM(source.b)") == (
            f"CASE WHEN COALESCE({term}, SUM(source.b)) IS NOT NULL "
            f"THEN (COALESCE({term}, 0) - COALESCE(SUM(source.b), 0)) END"
        )

    def test_a_chain_as_operand_of_a_division_or_argument_of_a_function(self):
        sql = blank_as_zero_sums(
            "(SUM(source.a) - SUM(source.b)) / NULLIF(SUM(source.c) + SUM(source.d), 0)"
        )
        numerator = (
            "(CASE WHEN COALESCE(SUM(source.a), SUM(source.b)) IS NOT NULL "
            "THEN (COALESCE(SUM(source.a), 0) - COALESCE(SUM(source.b), 0)) END)"
        )
        denominator = (
            "NULLIF(CASE WHEN COALESCE(SUM(source.c), SUM(source.d)) IS NOT NULL "
            "THEN (COALESCE(SUM(source.c), 0) + COALESCE(SUM(source.d), 0)) END, 0)"
        )
        assert sql == f"{numerator} / {denominator}"
        assert unguarded_divisions(sql) == []


class TestLeftAsItIs:
    @pytest.mark.parametrize(
        "sql",
        [
            "SUM(source.a)",
            "SUM(source.a - source.b)",  # row arithmetic: NULL propagates in DAX too
            "SUM(source.a) * SUM(source.b)",  # a BLANK factor gives BLANK
            "SUM(source.a) / NULLIF(SUM(source.b), 0)",  # sql_division owns division
            "SUM(source.a) - SUM(source.b) * 2",  # a product as a term: not in part
            "CASE WHEN SUM(source.a) > 0 THEN SUM(source.a) - SUM(source.b) END",
            "SUM(source.a) OVER (ORDER BY source.d) - SUM(source.b)",
            "COALESCE(SUM(source.a), 0) - COALESCE(SUM(source.b), 0)",
            "source.a - source.b",
            "",
        ],
    )
    def test_unchanged(self, sql):
        assert blank_as_zero_sums(sql) == sql

    @pytest.mark.parametrize(
        "sql",
        [
            f"{A} - {B}",
            f"({A}) + ({B})",
            "SUM(source.a) + 5",
            "(MEASURE(a) - MEASURE(b)) / 100",
            "ROUND(SUM(source.a) - SUM(source.b), 2)",
        ],
    )
    def test_applying_it_twice_changes_nothing(self, sql):
        once = blank_as_zero_sums(sql)
        assert once != sql and blank_as_zero_sums(once) == once


class TestOneImplementationOnEveryPath:
    def test_the_sanitizer_applies_it_to_every_non_base_measure(self):
        sql, note = sanitize_measure_sql(f"{A} - {B}", is_base=False)
        assert sql == blank_as_zero_sums(f"{A} - {B}") and note is None

    def test_measure_arithmetic_uses_the_same_function(self):
        assert _blank_as_zero("MEASURE(a) - MEASURE(b)") == blank_as_zero_sums(
            "MEASURE(a) - MEASURE(b)"
        )

    def test_the_guards_accept_the_rewritten_llm_answer(self):
        assert rejection_reason(NET_DAX, f"{A} - {B}") is None

    def test_an_llm_answer_is_emitted_blank_as_zero(self):
        measure = TranslationResult(
            measure_name="net",
            original_name="Net",
            sql_expr=None,
            is_translatable=False,
            skip_reason="No matching pattern",
            dax_expression=NET_DAX,
            confidence="none",
            category="unassigned",
        )
        _apply_parsed(measure, {"success": True, "sql_expr": f"{A} - {B}"})
        assert measure.is_translatable
        emitted, _ = sanitize_measure_sql(measure.sql_expr, is_base=False)
        assert emitted.startswith(f"CASE WHEN COALESCE({A}, {B}) IS NOT NULL THEN (")


@pytest.mark.parametrize(
    "sql, expected",
    [
        # 1 - DIVIDE(BLANK, BLANK) is 1 in DAX.
        (
            "1 - MEASURE(n) / NULLIF(MEASURE(g), 0)",
            "(1 - COALESCE(MEASURE(n) / NULLIF(MEASURE(g), 0), 0))",
        ),
        (
            "MEASURE(a) - MEASURE(b) / MEASURE(c)",
            "CASE WHEN COALESCE(MEASURE(a), MEASURE(b) / MEASURE(c)) IS NOT NULL "
            "THEN (COALESCE(MEASURE(a), 0) - COALESCE(MEASURE(b) / MEASURE(c), 0)) END",
        ),
        # A product is not a quotient: left as it is.
        ("1 - MEASURE(n) * MEASURE(g)", "1 - MEASURE(n) * MEASURE(g)"),
    ],
)
def test_quotient_terms_only_when_asked(sql, expected):
    assert blank_as_zero_sums(sql) == sql  # off by default: unchanged
    assert blank_as_zero_sums(sql, quotients=True) == expected
    assert blank_as_zero_sums(expected, quotients=True) == expected  # idempotent
