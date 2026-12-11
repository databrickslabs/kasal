"""An LLM translation keeps what the DAX says: a referenced measure's own filter, and DIVIDE's
alternate result.

Two latent defects of one run (made-up names here):

* ``CALCULATE([Lost Time], Facts[kbi] IN {...})`` where ``[Lost Time]`` filters on version
  "0000" came back as ``SUM(x) FILTER (WHERE kbi IN ...)``: the version filter was gone;
* ``DIVIDE(a, b, 0)`` came back as ``a / NULLIF(b, 0)``: NULL instead of 0 on a zero
  denominator.

The first is refused with the reason; the second is rewritten the way the rules write it when the
whole measure is that one quotient, and refused otherwise.
"""

from src.services.tools.metric_view_utils.data_classes import TranslationResult
from src.services.tools.metric_view_utils.dax_llm_fallback import _apply_parsed
from src.services.tools.metric_view_utils.dax_translator import DaxTranslator
from src.services.tools.metric_view_utils.llm_answer_checks import (
    KnownNames,
    own_filters,
    referenced_filter_violation,
)
from src.services.tools.metric_view_utils.sql_division import (
    alternate_kept,
    divide_alternates,
    divide_sql,
    dropped_divide_alternate,
    with_divide_alternate,
)
from src.services.tools.metric_view_utils.sql_measure_sanitizer import rejection_reason

LOST_TIME_SQL = "SUM(source.kbi_value) FILTER (WHERE source.version = '0000' AND source.level = 'C')"
KNOWN = KnownNames().with_measure_sql({"Lost Time": LOST_TIME_SQL})
VIEW = {"Lost Time": "lost_time"}
WRAPPED = 'CALCULATE([Lost Time], Facts[kbi] IN {"A", "B"})'


def _measure(dax: str) -> TranslationResult:
    return TranslationResult(
        measure_name="m",
        original_name="M",
        sql_expr=None,
        is_translatable=False,
        skip_reason="No matching pattern",
        dax_expression=dax,
        confidence="none",
        category="unassigned",
    )


# ── (a) the referenced measure's own filter ──────────────────────────────────


class TestOwnFilters:
    def test_every_and_term_of_every_filter_clause(self):
        assert own_filters(LOST_TIME_SQL) == [
            "source.version = '0000'",
            "source.level = 'C'",
        ]

    def test_an_or_in_parentheses_stays_one_term(self):
        sql = "SUM(source.x) FILTER (WHERE (source.a = 1 OR source.b = 2) AND source.c = 'x')"
        assert own_filters(sql) == ["(source.a = 1 OR source.b = 2)", "source.c = 'x'"]

    def test_no_filter_clause_is_nothing(self):
        assert own_filters("SUM(source.x)") == []


class TestReferencedFilterViolation:
    def test_an_answer_without_the_inner_filter_is_refused(self):
        sql = "SUM(source.kbi_value) FILTER (WHERE source.kbi IN ('A', 'B'))"
        reason = referenced_filter_violation(WRAPPED, sql, KNOWN, VIEW)
        assert reason == (
            "the DAX reads [Lost Time], whose own filter (source.version = '0000') "
            "the SQL drops"
        )

    def test_an_answer_with_every_filter_is_kept_whatever_the_spacing(self):
        sql = (
            "SUM(source.kbi_value) FILTER (WHERE source.kbi IN ('A','B') "
            "AND `version`='0000' AND source.level = 'C')"
        )
        assert referenced_filter_violation(WRAPPED, sql, KNOWN, VIEW) is None

    def test_a_measure_call_keeps_the_filters(self):
        assert (
            referenced_filter_violation(
                "[Lost Time] * 2", "MEASURE(lost_time) * 2", KNOWN, VIEW
            )
            is None
        )

    def test_nothing_known_is_not_checked(self):
        assert (
            referenced_filter_violation(WRAPPED, "SUM(source.kbi_value)", None) is None
        )
        assert (
            referenced_filter_violation(WRAPPED, "SUM(source.kbi_value)", KnownNames())
            is None
        )

    def test_with_names_keeps_the_measure_sql(self):
        assert KNOWN.with_names(["x"]).measure_sql == {"Lost Time": LOST_TIME_SQL}

    def test_the_llm_answer_is_rejected_with_the_reason(self):
        m = _measure(WRAPPED)
        _apply_parsed(
            m,
            {
                "success": True,
                "sql_expr": "SUM(source.kbi_value) FILTER (WHERE source.kbi IN ('A', 'B'))",
            },
            original_to_snake=VIEW,
            known_names=KNOWN,
        )
        assert not m.is_translatable
        assert "whose own filter (source.version = '0000')" in m.skip_reason

    def test_the_llm_answer_with_the_filters_is_accepted(self):
        m = _measure(WRAPPED)
        sql = (
            "SUM(source.kbi_value) FILTER (WHERE source.kbi IN ('A', 'B') "
            "AND source.version = '0000' AND source.level = 'C')"
        )
        _apply_parsed(
            m,
            {"success": True, "sql_expr": sql},
            original_to_snake=VIEW,
            known_names=KNOWN,
        )
        assert m.is_translatable and m.sql_expr == sql


# ── (b) DIVIDE's alternate result ────────────────────────────────────────────

RATIO = "DIVIDE(SUM(Facts[weight]), SUM(Facts[units]), 0)"
QUOTIENT = "SUM(source.weight) / NULLIF(SUM(source.units), 0)"
KEPT = divide_sql("SUM(source.weight)", "SUM(source.units)", "0")


class TestDivideAlternates:
    def test_constants_other_than_blank(self):
        assert divide_alternates(RATIO) == ["0"]
        assert divide_alternates("DIVIDE([a], [b])") == []
        assert divide_alternates("DIVIDE([a], [b], BLANK())") == []
        assert divide_alternates("DIVIDE([a], [b], -1) + DIVIDE([c], [d], 0)") == [
            "-1",
            "0",
        ]

    def test_kept_forms(self):
        assert alternate_kept(KEPT, "0")
        assert alternate_kept(f"COALESCE({QUOTIENT}, 0)", "0")
        assert alternate_kept(f"COALESCE({QUOTIENT}, 0.0)", "0")
        # NULLIF's own 0 is the guard, not the alternate.
        assert not alternate_kept(QUOTIENT, "0")


class TestWithDivideAlternate:
    def test_the_single_quotient_is_rewritten_as_the_rules_write_it(self):
        assert with_divide_alternate(RATIO, QUOTIENT) == (KEPT, None)
        assert KEPT == (
            "CASE WHEN SUM(source.weight) IS NULL THEN NULL "
            "WHEN NULLIF(SUM(source.units), 0) IS NULL THEN 0 "
            "ELSE SUM(source.weight) / NULLIF(SUM(source.units), 0) END"
        )

    def test_a_var_return_divide_is_one_quotient_too(self):
        dax = "VAR w = SUM(Facts[weight]) RETURN DIVIDE(w - 1, SUM(Facts[units]), 0)"
        sql = "(SUM(source.weight) - 1) / NULLIF(SUM(source.units), 0)"
        rewritten, reason = with_divide_alternate(dax, sql)
        assert reason is None
        assert rewritten.startswith(
            "CASE WHEN (SUM(source.weight) - 1) IS NULL THEN NULL "
            "WHEN NULLIF(SUM(source.units), 0) IS NULL THEN 0"
        )

    def test_a_quotient_inside_more_arithmetic_is_refused(self):
        dax = f"{RATIO} * 100"
        sql = f"{QUOTIENT} * 100"
        assert with_divide_alternate(dax, sql) == (
            sql,
            "DIVIDE alternate result 0 dropped: the DAX returns 0 for a zero or blank "
            "denominator, the SQL returns NULL",
        )

    def test_a_kept_alternate_and_no_alternate_are_left_alone(self):
        assert with_divide_alternate(RATIO, f"COALESCE({QUOTIENT}, 0)")[1] is None
        assert with_divide_alternate("DIVIDE([a], [b])", QUOTIENT) == (QUOTIENT, None)

    def test_a_non_constant_alternate_is_refused(self):
        _sql, reason = with_divide_alternate("DIVIDE([a], [b], [c])", QUOTIENT)
        assert reason == "DIVIDE alternate result is not a constant"


class TestTheGuards:
    def test_rejection_reason_refuses_a_dropped_alternate(self):
        assert "alternate result 0 dropped" in rejection_reason(RATIO, QUOTIENT)
        assert rejection_reason(RATIO, KEPT) is None

    def test_dropped_divide_alternate_is_none_when_kept(self):
        assert dropped_divide_alternate(RATIO, KEPT) is None

    def test_the_llm_answer_gets_the_alternate_back(self):
        m = _measure(RATIO)
        _apply_parsed(m, {"success": True, "sql_expr": QUOTIENT}, original_to_snake={})
        assert m.is_translatable
        assert m.sql_expr == KEPT

    def test_the_llm_answer_that_cannot_be_rewritten_is_refused(self):
        m = _measure(f"{RATIO} * 100")
        _apply_parsed(
            m, {"success": True, "sql_expr": f"{QUOTIENT} * 100"}, original_to_snake={}
        )
        assert not m.is_translatable
        assert "alternate result 0 dropped" in m.skip_reason


class TestRulePath:
    def test_a_remaining_divide_keeps_its_alternate(self):
        translator = DaxTranslator({})
        out = translator._resolve_remaining_dax(
            "DIVIDE(SUM(source.weight), SUM(source.units), 0)"
        )
        assert out == KEPT

    def test_a_remaining_divide_without_alternate_is_a_guarded_quotient(self):
        translator = DaxTranslator({})
        out = translator._resolve_remaining_dax(
            "DIVIDE(SUM(source.weight), COALESCE(SUM(source.units), 1))"
        )
        assert out == "SUM(source.weight) / NULLIF(COALESCE(SUM(source.units), 1), 0)"
