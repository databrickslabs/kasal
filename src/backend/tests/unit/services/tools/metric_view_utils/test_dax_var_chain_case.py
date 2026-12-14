"""DAX variables are read as Power BI reads them: case-insensitively, a CALCULATE-valued
variable is its measure, and DIVIDE takes a third (alternate) argument.

The fixture is the shape of a real ratio measure (a selector variable unused in RETURN, three
CALCULATE-valued variables, ``RETURN`` on its own line, ``DIVIDE(A, C, BLANK())``) with made-up
measure names. Before the fix the RETURN was never substituted (its ``RETURN`` had no text on its
line) and the bare names reached the SQL as ``A / NULLIF(C, 0)``, which the warehouse refuses.
"""

from src.services.tools.metric_view_utils import measure_arithmetic as ma
from src.services.tools.metric_view_utils.dax_var_chain import (
    code_text,
    extract_divide_args,
    resolve_var_chain,
)

RATIO = """var x = SELECTEDVALUE('Mode_Selector'[Mode])
var a = CALCULATE([Base Amount])
var b = CALCULATE([Volume Count])
var c = CALCULATE([Total Amount])
RETURN
DIVIDE(A,C,BLANK())"""

REFS = {"Base Amount", "Volume Count", "Total Amount"}
SNAKE = {name: name.lower().replace(" ", "_") for name in REFS}


def _return_line(text: str) -> str:
    return text.split("\n")[-1]


def _sql(dax: str, refs: set[str] = REFS) -> str | None:
    return ma._to_sql(dax, refs, SNAKE, resolve_var_chain, extract_divide_args)


# ── Resolution: names, CALCULATE-valued variables, RETURN on its own line ──────────────────


def test_a_calculate_valued_variable_is_inlined_as_its_measure_reference() -> None:
    assert _return_line(resolve_var_chain(RATIO)) == (
        "return DIVIDE([Base Amount],[Total Amount],BLANK())"
    )


def test_the_unused_selector_variable_is_not_in_the_return() -> None:
    assert "Mode_Selector" not in _return_line(resolve_var_chain(RATIO))


def test_the_ratio_translates_to_the_measures_ratio_not_to_bare_names() -> None:
    assert _sql(RATIO) == ("MEASURE(base_amount) / NULLIF(MEASURE(total_amount), 0)")


def test_variable_names_are_case_insensitive() -> None:
    dax = "var total = [Base Amount]\nRETURN TOTAL * 2"
    assert _return_line(resolve_var_chain(dax)) == "return [Base Amount] * 2"


def test_a_variable_that_refers_to_a_variable_is_inlined_through_it() -> None:
    dax = "var a = CALCULATE([Base Amount])\nvar b = A * 2\nRETURN b + A"
    assert _return_line(resolve_var_chain(dax)) == (
        "return [Base Amount] * 2 + [Base Amount]"
    )


def test_a_name_inside_a_string_or_brackets_is_not_a_variable() -> None:
    dax = 'var a = [Base Amount]\nRETURN IF([A] = "a", A, 0)'
    assert _return_line(resolve_var_chain(dax)) == (
        'return IF([A] = "a", [Base Amount], 0)'
    )


def test_a_variable_with_a_filter_is_not_inlined() -> None:
    dax = "var a = CALCULATE([Base Amount], Facts[Kind] = 1)\nRETURN a"
    # Nothing inlined: the text comes back as it was, RETURN and all.
    assert _return_line(resolve_var_chain(dax)) == "RETURN a"


def test_a_name_in_a_code_text_helper_is_blanked_only_outside_strings_and_brackets() -> (
    None
):
    assert code_text('A + [A] + "A" + `A`').strip().split() == ["A", "+", "+", "+"]


# ── DIVIDE with a third argument ─────────────────────────────────────────────────────────


def test_a_blank_alternate_is_the_plain_guarded_quotient() -> None:
    assert _sql("DIVIDE([Base Amount],[Total Amount],BLANK())") == (
        "MEASURE(base_amount) / NULLIF(MEASURE(total_amount), 0)"
    )


def test_a_numeric_alternate_is_returned_on_a_zero_denominator() -> None:
    assert _sql("DIVIDE([Base Amount],[Total Amount],0)") == (
        "CASE WHEN MEASURE(base_amount) IS NULL THEN NULL "
        "WHEN NULLIF(MEASURE(total_amount), 0) IS NULL THEN 0 "
        "ELSE MEASURE(base_amount) / NULLIF(MEASURE(total_amount), 0) END"
    )


def test_a_non_constant_alternate_stays_open() -> None:
    assert _sql("DIVIDE([Base Amount],[Total Amount],[Volume Count])") is None


class _FilteredTranslator:
    """The measure resolutions the calculated-measure ratio reads (a base SUM per measure)."""

    _measure_resolutions = {
        "Base Amount": {"base_expr": "SUM(source.amount)", "base_filters": []},
        "Total Amount": {"base_expr": "SUM(source.total)", "base_filters": []},
    }


def _ratio(dax: str) -> tuple[str | None, str]:
    from src.services.tools.metric_view_utils import dax_patterns

    match = dax_patterns.match_calc_measure_code_ratio(dax, "ratio")
    assert match is not None
    return dax_patterns.translate_calc_measure_code_ratio(
        match, dax, "table", _FilteredTranslator()
    )


def test_the_calculated_ratio_reads_its_variables_in_any_case() -> None:
    dax = (
        'var a = CALCULATE([Base Amount], Facts[Kind] = "x")\n'
        'var C = CALCULATE([Total Amount], Facts[Kind] = "x")\n'
        "RETURN\nDIVIDE(A,c,0)"
    )
    sql, reason = _ratio(dax)
    assert reason == ""
    assert sql is not None and sql.startswith(
        "CASE WHEN SUM(CASE WHEN source.Kind = 'x'"
    )
    assert "THEN 0 ELSE" in sql


def test_the_calculated_ratio_with_a_blank_alternate_is_the_guarded_quotient() -> None:
    dax = (
        'var a = CALCULATE([Base Amount], Facts[Kind] = "x")\n'
        'var c = CALCULATE([Total Amount], Facts[Kind] = "x")\n'
        "RETURN\nDIVIDE(A,C,BLANK())"
    )
    sql, _ = _ratio(dax)
    assert sql is not None and sql.endswith(
        "/ NULLIF(SUM(CASE WHEN source.Kind = 'x' THEN source.total END), 0)"
    )
    assert "CASE WHEN SUM" not in sql


def test_the_calculated_ratio_with_a_non_constant_alternate_stays_open() -> None:
    dax = (
        'var a = CALCULATE([Base Amount], Facts[Kind] = "x")\n'
        'var c = CALCULATE([Total Amount], Facts[Kind] = "x")\n'
        "RETURN\nDIVIDE(A,C,[Volume Count])"
    )
    sql, _ = _ratio(dax)
    assert sql is None


def test_a_variable_that_is_a_divide_with_an_alternate_resolves_too() -> None:
    dax = (
        "var a = CALCULATE([Base Amount])\nvar c = CALCULATE([Total Amount])\n"
        "var q = DIVIDE(A, C, 0)\nRETURN Q"
    )
    assert _sql(dax) == (
        "CASE WHEN MEASURE(base_amount) IS NULL THEN NULL "
        "WHEN NULLIF(MEASURE(total_amount), 0) IS NULL THEN 0 "
        "ELSE MEASURE(base_amount) / NULLIF(MEASURE(total_amount), 0) END"
    )
