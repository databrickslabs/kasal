"""Division in emitted SQL: a zero or NULL denominator is NULL (DAX BLANK), never an error.

DAX's ``DIVIDE`` returns BLANK (or a constant alternate) on a zero or blank denominator, and the
best-practice page recommends BLANK for measures. Databricks SQL under ANSI mode raises
DIVIDE_BY_ZERO for ``a / 0``, so every emitted quotient divides by ``NULLIF(b, 0)``.
"""

import pytest

from src.services.tools.metric_view_utils.dax_translator import DaxTranslator
from src.services.tools.metric_view_utils.dax_var_chain import (
    divide_alternate,
    extract_divide_args,
)
from src.services.tools.metric_view_utils.measure_arithmetic import _division, _to_sql
from src.services.tools.metric_view_utils.sql_division import (
    constant_alternate,
    divide_sql,
    null_safe_divisions,
    operand,
)
from src.services.tools.metric_view_utils.sql_measure_sanitizer import (
    rejection_reason,
    sanitize_measure_sql,
)


class TestNullSafeDivisions:
    @pytest.mark.parametrize(
        ("sql", "expected"),
        [
            ("a / b", "a / NULLIF(b, 0)"),
            ("SUM(source.x)/SUM(source.y)", "SUM(source.x)/NULLIF(SUM(source.y), 0)"),
            # the parenthesised denominator is one operand
            (
                "MEASURE(w)/(MEASURE(w)+MEASURE(l))",
                "MEASURE(w)/NULLIF((MEASURE(w)+MEASURE(l)), 0)",
            ),
            # left-to-right: the numerator keeps its product, the denominator is guarded
            ("a * b / c", "a * b / NULLIF(c, 0)"),
            ("a / b * c", "a / NULLIF(b, 0) * c"),
            # a function call and a sign are one operand
            ("x / SUM(source.y) + 1", "x / NULLIF(SUM(source.y), 0) + 1"),
            ("x/-y", "x/NULLIF(-y, 0)"),
            # nested quotients are rewritten inside the denominator too
            (
                "(a/b)/(c/d)",
                "(a/NULLIF(b, 0))/NULLIF((c/NULLIF(d, 0)), 0)",
            ),
            ("x / 0", "x / NULLIF(0, 0)"),
        ],
    )
    def test_bare_quotient_divides_by_nullif(self, sql, expected):
        assert null_safe_divisions(sql) == expected

    @pytest.mark.parametrize(
        "sql",
        [
            "x / 100",  # a non-zero literal cannot be zero
            "x / 2.5",
            "x / NULLIF(y, 0)",  # already guarded
            "SUM(source.a) / NULLIF(SUM(source.b), 0)",
            "SUM(source.a) + SUM(source.b)",  # no division at all
        ],
    )
    def test_safe_or_literal_denominators_are_left_alone(self, sql):
        assert null_safe_divisions(sql) == sql

    def test_a_slash_inside_a_string_literal_is_not_an_operator(self):
        sql = "CONCAT('a/b', x) / y"
        assert null_safe_divisions(sql) == "CONCAT('a/b', x) / NULLIF(y, 0)"

    def test_is_idempotent(self):
        once = null_safe_divisions("a / (b + c) / d")
        assert null_safe_divisions(once) == once


class TestDivideSql:
    def test_without_alternate_is_nullif(self):
        assert divide_sql("a", "b") == "a / NULLIF(b, 0)"

    def test_a_sum_numerator_stays_together(self):
        assert divide_sql("a + b", "c") == "(a + b) / NULLIF(c, 0)"

    def test_a_constant_alternate_applies_on_zero_or_blank_denominator(self):
        assert divide_sql("a", "b", "0") == (
            "CASE WHEN NULLIF(b, 0) IS NULL THEN 0 ELSE a / NULLIF(b, 0) END"
        )

    def test_operand_parenthesises_only_a_compound(self):
        assert operand("a") == "a"
        assert operand("SUM(x) * 2") == "(SUM(x) * 2)"
        assert operand("f(a + b)") == "f(a + b)"


class TestConstantAlternate:
    def test_none_and_blank_mean_the_default(self):
        assert constant_alternate(None) == (True, None)
        assert constant_alternate("BLANK()") == (True, None)
        assert constant_alternate("blank ( )") == (True, None)
        # the DAX preclean rewrites BLANK() to NULL before a DIVIDE is read
        assert constant_alternate("NULL") == (True, None)

    def test_a_numeric_constant_is_kept(self):
        assert constant_alternate("0") == (True, "0")
        assert constant_alternate("-1.5") == (True, "-1.5")

    @pytest.mark.parametrize("text", ["[Other]", "SUM(Fact[x])", "'Table'[col]"])
    def test_a_non_constant_is_refused(self, text):
        assert constant_alternate(text) == (False, None)


class TestDivideAlternate:
    def test_third_argument_of_the_first_divide(self):
        assert divide_alternate("CALCULATE(DIVIDE(a, b, 0), X)") == "0"

    def test_no_third_argument(self):
        assert divide_alternate("DIVIDE(a, b)") is None

    def test_nested_commas_do_not_count(self):
        assert divide_alternate("DIVIDE(f(a, b), c, BLANK())") == "BLANK()"


class TestArithmeticPath:
    def test_measure_arithmetic_division_is_guarded(self):
        assert _division(
            "DIVIDE(MEASURE(a), MEASURE(b))", "MEASURE(a)", "MEASURE(b)"
        ) == ("MEASURE(a) / NULLIF(MEASURE(b), 0)")

    def test_a_non_constant_alternate_is_not_reproduced(self):
        assert (
            _division(
                "DIVIDE(MEASURE(a), MEASURE(b), [Other])", "MEASURE(a)", "MEASURE(b)"
            )
            is None
        )

    def test_a_raw_operator_ratio_is_guarded_by_the_sanitizer(self):
        # regional_sales_sample "Close %": DAX ``[Won]/([Won]+[Lost])`` emitted a bare ``/``
        sql, _note = sanitize_measure_sql(
            "MEASURE(count_of_won)/(MEASURE(count_of_won)+MEASURE(count_of_lost))",
            is_base=False,
        )
        assert sql == (
            "MEASURE(count_of_won)/NULLIF((MEASURE(count_of_won)+MEASURE(count_of_lost)), 0)"
        )

    def test_the_arithmetic_resolver_refuses_a_non_constant_alternate_end_to_end(self):
        sql = _to_sql(
            "DIVIDE([A], [B], [Other])",
            {"A", "B", "Other"},
            {"A": "a", "B": "b", "Other": "other"},
            lambda expr: expr,
            extract_divide_args,
        )
        assert sql is None


def _translate(dax: str):
    translator = DaxTranslator({"measure_resolutions": {}})
    translator.set_model_relationships([])
    return translator.translate(
        {"measure_name": "m", "dax_expression": dax, "original_name": "m"}, "Fact"
    )


class TestDaxDivide:
    def test_a_zero_alternate_is_applied_when_the_denominator_is_zero(self):
        result = _translate("DIVIDE(SUM(Fact[a]), SUM(Fact[b]), 0)")
        assert result.is_translatable, result.skip_reason
        assert result.sql_expr == (
            "CASE WHEN NULLIF(SUM(source.b), 0) IS NULL THEN 0 "
            "ELSE SUM(source.a) / NULLIF(SUM(source.b), 0) END"
        )

    def test_a_two_argument_divide_is_guarded(self):
        result = _translate("DIVIDE(SUM(Fact[a]), SUM(Fact[b]))")
        assert result.is_translatable, result.skip_reason
        assert result.sql_expr == "SUM(source.a) / NULLIF(SUM(source.b), 0)"

    def test_a_non_constant_alternate_is_not_translated(self):
        result = _translate("DIVIDE(SUM(Fact[a]), SUM(Fact[b]), SUM(Fact[c]))")
        assert not result.is_translatable
        assert "not a constant" in (result.skip_reason or "")

    def test_the_guard_accepts_the_guarded_form(self):
        assert (
            rejection_reason("DIVIDE(a, b)", "SUM(source.a) / NULLIF(SUM(source.b), 0)")
            is None
        )
