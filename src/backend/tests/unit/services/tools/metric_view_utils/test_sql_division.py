"""Division in emitted SQL: a zero or NULL denominator is NULL (DAX BLANK), never an error.

DAX's ``DIVIDE`` returns BLANK (or a constant alternate) on a zero or blank denominator, and the
best-practice page recommends BLANK for measures. Databricks SQL under ANSI mode raises
DIVIDE_BY_ZERO for ``a / 0``, so every emitted quotient divides by ``NULLIF(b, 0)``.
"""

import re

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
    unguarded_divisions,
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
            "CASE WHEN a IS NULL THEN NULL WHEN NULLIF(b, 0) IS NULL THEN 0 "
            "ELSE a / NULLIF(b, 0) END"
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
        # The denominator is a sum of measures: a blank one counts as 0 (sql_blank_arithmetic).
        assert sql == (
            "MEASURE(count_of_won)/NULLIF((CASE WHEN COALESCE(MEASURE(count_of_won), "
            "MEASURE(count_of_lost)) IS NOT NULL THEN (COALESCE(MEASURE(count_of_won), 0) "
            "+ COALESCE(MEASURE(count_of_lost), 0)) END), 0)"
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
            "CASE WHEN SUM(source.a) IS NULL THEN NULL "
            "WHEN NULLIF(SUM(source.b), 0) IS NULL THEN 0 "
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


# ---- guarded denominators: the operand grammar (keywords, casts, comments, strings) ----

_VALID_MEASURE_SQL = [
    "SUM(source.a) / SUM(source.b)",
    "SUM(source.a) / CASE WHEN SUM(source.b) = 0 THEN 1 ELSE SUM(source.b) END",
    "CASE WHEN SUM(source.b) > 0 THEN SUM(source.a) END / SUM(source.b)",
    "SUM(source.a) / NULLIF(SUM(source.b), 0)",
    "SUM(source.a) / (SUM(source.b) + SUM(source.c))",
    "a * b / c",
    "a / b * c",
    "a / b / c",
    "a / (b * c)",
    "a / -b",
    "a / - (b + c)",
    "a / b::int",
    "a / CAST(b AS DECIMAL(10, 2))",
    "a / b::DECIMAL(10, 2)",
    "a / CAST(SUM(source.b) AS DOUBLE)",
    "a / COUNT(DISTINCT source.id)",
    "a / COALESCE(SUM(source.b), 0)",
    "a / IF(b > 0, b, NULL)",
    "a / f(g(h(b), 1), (2))",
    "SUM(source.a) / SUM(source.b) * 100",
    "(SUM(source.a) + 1) / (SUM(source.b) - 1)",
    "a / `my column`",
    "a / `my column` / `other col`",
    "a / source.`my col`",
    "a / b.c.d",
    "a / NULL",
    "a / TRUE",
    "a / CASE WHEN x THEN 1 ELSE 2 END * 3",
    "a + b / c - d",
    "x / 100 + y / z",
    "x / 2.5",
    "a / 1e3",
    "CONCAT('a / b', x / y)",
    'CONCAT("a / b", x / y)',
    "CASE WHEN a = 'x/y' THEN b / c ELSE 0 END",
    "/* ratio: x / y */ a / b",
    "a / b -- a / c\n",
    "a /* x / y */ / b",
    "SUM(source.a) / SUM(source.b) /* keep / as is */",
    "a / (b / c)",
    "a / (CASE WHEN c = 0 THEN 1 ELSE c END)",
    "(a / b) / (c / d)",
    "a / b[0]",
    "a / (b)::int",
]


def _balanced(sql: str) -> bool:
    """Parentheses, brackets and quotes balance outside comments: the sanity check the
    tests use in place of a SQL parser (sqlglot is not a dependency)."""
    depth = 0
    pos = 0
    while pos < len(sql):
        ch = sql[pos]
        if sql.startswith("/*", pos):
            end = sql.find("*/", pos + 2)
            if end < 0:
                return False
            pos = end + 2
            continue
        if sql.startswith("--", pos):
            end = sql.find("\n", pos)
            pos = len(sql) if end < 0 else end
            continue
        if ch in "'\"`":
            end = sql.find(ch, pos + 1)
            if end < 0:
                return False
            pos = end + 1
            continue
        if ch in "([":
            depth += 1
        elif ch in ")]":
            depth -= 1
            if depth < 0:
                return False
        pos += 1
    return depth == 0


def _case_balanced(sql: str) -> bool:
    words = re.findall(r"\b(CASE|END)\b", _code_only(sql), re.IGNORECASE)
    depth = 0
    for word in words:
        depth += 1 if word.upper() == "CASE" else -1
        if depth < 0:
            return False
    return depth == 0


def _code_only(sql: str) -> str:
    """``sql`` with comments and string or quoted-name literals blanked."""
    return re.sub(
        r"/\*.*?\*/|--[^\n]*|'(?:[^']|'')*'|\"(?:[^\"]|\"\")*\"|`[^`]*`",
        " ",
        sql,
        flags=re.DOTALL,
    )


def _every_quotient_is_guarded(sql: str) -> bool:
    """Each ``/`` operator (outside comments and literals) divides by a guarded operand."""
    code = _code_only(sql)
    for match in re.finditer(r"/", code):
        tail = code[match.end() :].lstrip()
        if not (
            tail.upper().startswith("NULLIF(") or re.match(r"-?\d+(\.\d+)?\b", tail)
        ):
            return False
        if re.match(r"-?0+(\.0+)?\b", tail):
            return False
    return True


class TestDenominatorShapes:
    def test_a_case_denominator_is_guarded_as_one_operand(self):
        # the defect: this came out as ``a / NULLIF(CASE, 0) WHEN ...`` (invalid SQL)
        assert null_safe_divisions(
            "SUM(source.a) / CASE WHEN SUM(source.b) = 0 THEN 1 ELSE SUM(source.b) END"
        ) == (
            "SUM(source.a) / NULLIF(CASE WHEN SUM(source.b) = 0 THEN 1 "
            "ELSE SUM(source.b) END, 0)"
        )

    def test_a_case_denominator_is_not_reported_unguarded(self):
        sql = (
            "SUM(source.a) / CASE WHEN SUM(source.b) = 0 THEN 1 ELSE SUM(source.b) END"
        )
        assert unguarded_divisions(sql) == []
        assert rejection_reason("DIVIDE(a, b)", null_safe_divisions(sql)) is None

    @pytest.mark.parametrize(
        ("sql", "expected"),
        [
            ("a / b::int", "a / NULLIF(b::int, 0)"),
            ("a / b::DECIMAL(10, 2)", "a / NULLIF(b::DECIMAL(10, 2), 0)"),
            ("a / CAST(b AS INT)", "a / NULLIF(CAST(b AS INT), 0)"),
            ("a / -b", "a / NULLIF(-b, 0)"),
            ("a / (b * c)", "a / NULLIF((b * c), 0)"),
            ("a / b / c", "a / NULLIF(b, 0) / NULLIF(c, 0)"),
            ("a / COUNT(DISTINCT x)", "a / NULLIF(COUNT(DISTINCT x), 0)"),
            ("a / `my col`", "a / NULLIF(`my col`, 0)"),
            ("a / b[0]", "a / NULLIF(b[0], 0)"),
            (
                "a / CASE WHEN c THEN 1 ELSE 2 END * 3",
                "a / NULLIF(CASE WHEN c THEN 1 ELSE 2 END, 0) * 3",
            ),
        ],
    )
    def test_denominator_shapes_are_wrapped_whole(self, sql, expected):
        assert null_safe_divisions(sql) == expected

    def test_a_cast_denominator_that_can_be_zero_after_the_cast_is_guarded(self):
        # b = 0.5: b::int is 0, so the guard must sit on the cast, not inside it
        assert null_safe_divisions("a / b::int") != "a / NULLIF(b, 0)::int"


class TestCommentsAndLiterals:
    def test_a_slash_inside_a_block_comment_is_not_touched(self):
        assert (
            null_safe_divisions("/* x / y */ a / b") == "/* x / y */ a / NULLIF(b, 0)"
        )

    def test_a_slash_inside_a_line_comment_is_not_touched(self):
        assert null_safe_divisions("a / b -- a / c\n") == "a / NULLIF(b, 0) -- a / c\n"

    def test_a_comment_between_operator_and_operand_is_kept(self):
        assert null_safe_divisions("a / /* d */ b") == "a / /* d */ NULLIF(b, 0)"

    def test_a_slash_inside_a_string_literal_is_not_touched(self):
        assert (
            null_safe_divisions("CONCAT('a / b', x / y)")
            == "CONCAT('a / b', x / NULLIF(y, 0))"
        )

    def test_a_slash_inside_a_double_quoted_literal_is_not_touched(self):
        assert (
            null_safe_divisions('CONCAT("a / b", x / y)')
            == 'CONCAT("a / b", x / NULLIF(y, 0))'
        )

    def test_a_slash_inside_a_backticked_name_is_not_touched(self):
        assert null_safe_divisions("`a / b` / c") == "`a / b` / NULLIF(c, 0)"


class TestUnguardableDenominators:
    @pytest.mark.parametrize(
        "sql",
        [
            "a / NOT b",
            "a / INTERVAL 1 DAY",
            "a / (b + c",  # unbalanced
            "a / ",  # nothing after the operator
            "a / *",
            "a / 'text'",
            "a / .5",
        ],
    )
    def test_a_shape_that_cannot_be_guarded_is_left_as_it_is_and_reported(self, sql):
        assert null_safe_divisions(sql) == sql
        assert unguarded_divisions(sql) != []

    def test_the_guard_reports_unguarded_through_rejection_reason(self):
        sql = "a / NOT b"
        reason = rejection_reason("DIVIDE(a, b)", sql)
        assert reason is not None and "not NULL-guarded" in reason


class TestPropertyOverValidSql:
    @pytest.mark.parametrize("sql", _VALID_MEASURE_SQL)
    def test_output_keeps_balanced_parentheses_and_case_blocks(self, sql):
        out = null_safe_divisions(sql)
        assert _balanced(sql)
        assert _balanced(out), out
        assert _case_balanced(out), out

    @pytest.mark.parametrize("sql", _VALID_MEASURE_SQL)
    def test_every_quotient_is_guarded_in_the_output(self, sql):
        assert _every_quotient_is_guarded(null_safe_divisions(sql)), sql

    @pytest.mark.parametrize("sql", _VALID_MEASURE_SQL)
    def test_no_shape_in_the_list_is_reported_unguarded(self, sql):
        assert unguarded_divisions(sql) == [], sql

    @pytest.mark.parametrize("sql", _VALID_MEASURE_SQL)
    def test_is_idempotent(self, sql):
        once = null_safe_divisions(sql)
        assert null_safe_divisions(once) == once


# ── DIVIDE(a, b, 0) evaluated (SQLite): what Power BI gives for each kind of row ──


def _evaluate(sql: str, rows: list[tuple]) -> object:
    import sqlite3

    con = sqlite3.connect(":memory:")
    try:
        con.execute("CREATE TABLE source (a REAL, b REAL)")
        con.executemany("INSERT INTO source VALUES (?, ?)", rows)
        expr = sql.replace("source.", "")
        return con.execute(f"SELECT {expr} FROM source").fetchone()[0]
    finally:
        con.close()


class TestDivideWithAlternateValues:
    SQL = _translate("DIVIDE(SUM(Fact[a]), SUM(Fact[b]), 0)").sql_expr

    def test_a_blank_numerator_and_blank_denominator_are_blank(self):
        # Power BI: blank (measured on a real model's grand total; dax.guide/divide).
        assert _evaluate(self.SQL, [(None, None)]) is None

    def test_a_blank_numerator_over_zero_is_blank(self):
        assert _evaluate(self.SQL, [(None, 0)]) is None

    @pytest.mark.parametrize("den", [0, None])
    def test_a_value_over_zero_or_blank_is_the_alternate(self, den):
        assert _evaluate(self.SQL, [(5, den)]) == 0

    def test_two_values_are_the_quotient(self):
        assert _evaluate(self.SQL, [(5, 2), (1, 2)]) == 1.5

    def test_the_latest_week_ratio_is_blank_where_every_term_is(self):
        num = "COALESCE(SUM(source.a), 0) + COALESCE(SUM(source.b), 0)"
        sql = divide_sql(
            num,
            "SUM(source.b)",
            "0",
            numerator_blank="COALESCE(SUM(source.a), SUM(source.b))",
        )
        assert _evaluate(sql, [(None, None)]) is None
        assert _evaluate(sql, [(3, None)]) == 0  # 3 + blank over a blank denominator
        assert _evaluate(sql, [(2, 2)]) == 2


# ---- a plain quotient: the guard, its precedence, and no second guard ----


class TestPlainQuotientGuard:
    @pytest.mark.parametrize(
        ("sql", "expected"),
        [
            (
                "MEASURE(base) / MEASURE(total)",
                "MEASURE(base) / NULLIF(MEASURE(total), 0)",
            ),
            # the sum is one numerator: it is divided as a whole, the denominator is guarded
            (
                "(COALESCE(MEASURE(base), 0) + COALESCE(MEASURE(vol), 0)) / MEASURE(total)",
                "(COALESCE(MEASURE(base), 0) + COALESCE(MEASURE(vol), 0)) "
                "/ NULLIF(MEASURE(total), 0)",
            ),
            # / and * bind left to right: the numerator keeps its product
            ("a * b / c", "a * b / NULLIF(c, 0)"),
            ("a / b * c", "a / NULLIF(b, 0) * c"),
            # a parenthesised denominator is one operand
            ("a / (b + c)", "a / NULLIF((b + c), 0)"),
            ("1 - a / b", "1 - a / NULLIF(b, 0)"),
        ],
    )
    def test_plain_division_denominator_is_guarded_with_precedence(self, sql, expected):
        assert null_safe_divisions(sql) == expected

    @pytest.mark.parametrize(
        "sql",
        ["a / NULLIF(b, 0)", "a / NULLIF(b, 0) * 100", "a / 100", "a / 2.5"],
    )
    def test_no_second_guard(self, sql):
        assert null_safe_divisions(sql) == sql

    @pytest.mark.parametrize(
        "sql",
        [
            "MEASURE(base) / MEASURE(total)",
            "a * b / c + d / e",
            "(a + b) / (c - d) * 2",
        ],
    )
    def test_guard_is_idempotent(self, sql):
        once = null_safe_divisions(sql)
        assert null_safe_divisions(once) == once
        assert "NULLIF(NULLIF(" not in once

    def test_a_denominator_the_guard_cannot_read_is_flagged(self):
        assert unguarded_divisions("a / NOT b") != []
        assert unguarded_divisions("a / NULLIF(b, 0)") == []
