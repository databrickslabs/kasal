"""Measure arithmetic: a measure that is arithmetic over measures of the view, resolved after
the LLM (or any later translator) has translated the measures it reads."""

from src.services.tools.metric_view_utils.data_classes import TranslationResult
from src.services.tools.metric_view_utils.dax_var_chain import (
    extract_divide_args,
    resolve_var_chain,
)
from src.services.tools.metric_view_utils.measure_arithmetic import (
    _if_blank_to_case,
    resolve_measure_arithmetic,
)


def _result(name, dax, sql=None):
    return TranslationResult(
        measure_name=name,
        original_name=name,
        sql_expr=sql,
        is_translatable=sql is not None,
        skip_reason="" if sql is not None else "LLM declined",
        dax_expression=dax,
        confidence="high",
        category="single_table" if sql is not None else "unassigned",
    )


def _run(translated, untranslatable, base_names):
    original_to_snake = {m.original_name: m.measure_name for m in translated}
    return resolve_measure_arithmetic(
        translated,
        untranslatable,
        base_names,
        original_to_snake,
        {},
        resolve_var_chain_fn=resolve_var_chain,
        extract_divide_args_fn=extract_divide_args,
    )


def test_ratio_over_measure_translated_later_is_resolved():
    # The LLM translated the two bases after the arithmetic pass ran; the late pass
    # resolves the ratio.
    translated = [
        _result("kbi_phc", "x", sql="SUM(source.phc)"),
        _result("kbi_ordered", "y", sql="SUM(source.ordered)"),
    ]
    untranslatable = [_result("kbi_pct", "DIVIDE([KBI phc], [KBI ordered], 0)")]
    base_names = {"kbi_phc", "kbi_ordered"}
    translated[0].original_name = "KBI phc"
    translated[1].original_name = "KBI ordered"
    out_t, out_u = _run(translated, untranslatable, base_names)
    assert out_u == []
    resolved = out_t[-1]
    assert resolved.measure_name == "kbi_pct"
    # DIVIDE(a, b, 0): the alternate result where the denominator is 0 or blank
    assert resolved.sql_expr == (
        "CASE WHEN MEASURE(kbi_phc) IS NULL THEN NULL "
        "WHEN NULLIF(MEASURE(kbi_ordered), 0) IS NULL THEN 0 "
        "ELSE MEASURE(kbi_phc) / NULLIF(MEASURE(kbi_ordered), 0) END"
    )
    assert resolved.category == "measure_arithmetic"
    assert "kbi_pct" in base_names


def test_chain_resolves_in_later_iteration():
    # b reads a, c reads b: a is translated, so b resolves first, then c.
    translated = [_result("a", "x", sql="SUM(source.a)")]
    translated[0].original_name = "A"
    untranslatable = [
        _result("c", "[B] * 2"),
        _result("b", "[A] + 1"),
    ]
    untranslatable[0].original_name = "C"
    untranslatable[1].original_name = "B"
    out_t, out_u = _run(translated, untranslatable, {"a"})
    assert out_u == []
    assert {m.measure_name for m in out_t} == {"a", "b", "c"}


def test_unresolved_reference_stays_untranslatable():
    translated = [_result("a", "x", sql="SUM(source.a)")]
    translated[0].original_name = "A"
    untranslatable = [_result("ratio", "[A] / [Missing]")]
    untranslatable[0].original_name = "Ratio"
    out_t, out_u = _run(translated, untranslatable, {"a"})
    assert [m.measure_name for m in out_u] == ["ratio"]
    assert len(out_t) == 1


def test_dax_only_construct_is_not_emitted():
    # SELECTEDVALUE is DAX-only: the measure is a slicer dispatch, never SQL.
    translated = [_result("a", "x", sql="SUM(source.a)")]
    translated[0].original_name = "A"
    untranslatable = [_result("switchy", "SWITCH(SELECTEDVALUE(T[x]), 1, [A], 0)")]
    untranslatable[0].original_name = "Switchy"
    out_t, out_u = _run(translated, untranslatable, {"a"})
    assert [m.measure_name for m in out_u] == ["switchy"]


def test_if_blank_guard_becomes_case():
    sql = _if_blank_to_case("IF(ISBLANK(MEASURE(x)), NULL, MEASURE(p) * 2)")
    assert sql == "CASE WHEN MEASURE(x) IS NULL THEN NULL ELSE (MEASURE(p) * 2) END"


def test_if_blank_guard_without_closing_paren_is_left_alone():
    expr = "IF(ISBLANK(MEASURE(x)), NULL, MEASURE(p)"
    assert _if_blank_to_case(expr) == expr


def test_a_calculate_left_in_the_sql_is_not_a_resolution():
    """``CALCULATE([Sales], <filter>)`` over a measure of the view used to be resolved to
    ``CALCULATE(MEASURE(sales), ...)``: not SQL. The measure stays open, with the finding, and
    nothing is resolved against it (so the LLM step is offered it)."""
    sales = _result("sales", "SUM(T[x])", "SUM(source.x)")
    online = _result("online", 'CALCULATE([sales], T[channel] = "Online")')
    online.skip_reason = "Cannot resolve [sales]"
    share = _result("share", "DIVIDE([online], [sales])")
    names = {"sales"}
    translated, untranslatable = _run([sales], [online, share], names)
    assert [m.measure_name for m in translated] == ["sales"]
    assert {m.measure_name for m in untranslatable} == {"online", "share"}
    assert online.sql_expr is None and "online" not in names
    assert online.skip_reason.startswith(
        "TODO — not emitted (would be silently wrong/invalid: untranslated DAX"
    )


def test_a_period_function_left_in_the_sql_is_not_a_resolution():
    sales = _result("sales", "SUM(T[x])", "SUM(source.x)")
    ytd = _result("ytd", "TOTALYTD([sales], Calendar[date])")
    _, untranslatable = _run([sales], [ytd], {"sales"})
    assert untranslatable == [ytd] and ytd.sql_expr is None


def test_the_llms_verdict_is_not_replaced_by_the_rules():
    sales = _result("sales", "SUM(T[x])", "SUM(source.x)")
    online = _result("online", 'CALCULATE([sales], T[channel] = "Online")')
    online.skip_reason = "LLM declined [unsupported] — no UC metric-view equivalent"
    _run([sales], [online], {"sales"})
    assert online.skip_reason.startswith("LLM declined")


def test_a_text_result_is_not_arithmetic():
    margin = _result("margin", "SUM(T[x])", "SUM(source.x)")
    colour = _result("colour", 'IF([margin] < 0.2, "#D64550", "#1AAB40")')
    colour.skip_reason = "No matching pattern"
    _, untranslatable = _run([margin], [colour], {"margin"})
    assert untranslatable == [colour] and colour.skip_reason == "No matching pattern"


def _ratio_run(dax):
    translated = [
        _result("base", "x", sql="SUM(source.base)"),
        _result("vol", "x", sql="SUM(source.vol)"),
        _result("total", "x", sql="SUM(source.total)"),
    ]
    for m, original in zip(translated, ["Base", "Vol", "Total"]):
        m.original_name = original
    ratio = _result("ratio", dax)
    ratio.original_name = "Ratio"
    out_t, _ = _run(translated, [ratio], {"base", "vol", "total"})
    return out_t[-1].sql_expr


def test_a_plain_quotient_of_measures_is_guarded_where_it_is_written():
    assert _ratio_run("[Base] / [Total]") == "MEASURE(base) / NULLIF(MEASURE(total), 0)"


def test_a_quotient_of_a_sum_is_guarded_on_its_denominator_only():
    sql = _ratio_run("([Base] + [Vol]) / [Total]")
    assert sql.endswith(" / NULLIF(MEASURE(total), 0)")
    assert sql.count("NULLIF(") == 1


def test_a_quotient_keeps_its_precedence_with_a_scale_factor():
    assert _ratio_run("[Base] / [Total] * 100") == (
        "MEASURE(base) / NULLIF(MEASURE(total), 0) * 100"
    )


def test_a_difference_from_a_quotient_keeps_the_quotient_guarded():
    assert _ratio_run("1 - [Base] / [Total]") == (
        "1 - MEASURE(base) / NULLIF(MEASURE(total), 0)"
    )
