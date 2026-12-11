"""``SUMX(FILTER(T, <cond>), T[x])`` terms added or subtracted translate by rule.

The fact is ``Sales`` (invented). The rule runs in the fast path, so the LLM is not asked,
and its terms are combined blank-as-zero (``sql_blank_arithmetic``).
"""

import pytest

from src.services.tools.metric_view_utils.dax_filtered_iterator_sums import (
    match_filtered_iterator_sum,
)
from src.services.tools.metric_view_utils.dax_translator import DaxTranslator

A = "SUM(source.amount) FILTER (WHERE source.kind = 'A')"
B = "SUM(source.amount) FILTER (WHERE source.kind = 'B')"
VAR_A = 'VAR a = CALCULATE(SUMX(FILTER(Sales, Sales[kind]="A"), Sales[amount]))'
VAR_B = 'VAR b = CALCULATE(SUMX(FILTER(Sales, Sales[kind]="B"), Sales[amount]))'
NET = f"{VAR_A} {VAR_B} RETURN a - b"


def _combined(first: str, operator: str, second: str) -> str:
    return (
        f"CASE WHEN COALESCE({first}, {second}) IS NOT NULL "
        f"THEN (COALESCE({first}, 0) {operator} COALESCE({second}, 0)) END"
    )


def _translate(dax: str, *, trivial_only: bool = True, view: str = "Sales"):
    translator = DaxTranslator({})
    translator.set_model_tables({"Sales", "Product"})
    return translator.translate(
        {"measure_name": "m", "original_name": "M", "dax_expression": dax},
        view,
        trivial_only=trivial_only,
    )


class TestTranslatedByRule:
    @pytest.mark.parametrize("trivial_only", [True, False])
    def test_the_reproduction_in_both_modes(self, trivial_only):
        result = _translate(NET, trivial_only=trivial_only)
        assert result.is_translatable
        assert result.sql_expr == _combined(A, "-", B)

    def test_a_sum_on_separate_lines(self):
        result = _translate(f"{VAR_A}\n{VAR_B}\nRETURN\n    a + b")
        assert result.sql_expr == _combined(A, "+", B)

    def test_iterators_without_calculate_and_with_spaced_calls(self):
        dax = (
            'VAR a = SUMX ( FILTER ( Sales, Sales[kind] = "A" ), Sales[amount] )\n'
            'VAR b = SUMX ( FILTER ( Sales, Sales[kind] = "B" ), Sales[amount] )\n'
            "RETURN a - b"
        )
        assert _translate(dax).sql_expr == _combined(A, "-", B)

    def test_terms_written_inline(self):
        dax = (
            'SUMX(FILTER(Sales, Sales[kind] = "A"), Sales[amount]) '
            '- CALCULATE(SUMX(FILTER(Sales, Sales[kind] = "B"), Sales[amount]))'
        )
        assert _translate(dax).sql_expr == _combined(A, "-", B)

    def test_three_terms_and_a_leading_minus(self):
        var_c = 'VAR c = SUMX(FILTER(Sales, Sales[qty] > 10), Sales[fee])'
        result = _translate(f"{VAR_A} {VAR_B} {var_c} RETURN -a + b - c")
        c = "SUM(source.fee) FILTER (WHERE source.qty > 10)"
        assert result.sql_expr == (
            f"CASE WHEN COALESCE(({A}), {B}, {c}) IS NOT NULL THEN "
            f"(-COALESCE(({A}), 0) + COALESCE({B}, 0) - COALESCE({c}, 0)) END"
        )

    def test_one_variable_returned(self):
        assert _translate(f"{VAR_A} RETURN a").sql_expr == A

    def test_a_variable_used_twice(self):
        assert _translate(f"{VAR_A} RETURN a + a").sql_expr == _combined(A, "+", A)


class TestNotThisRule:
    @pytest.mark.parametrize(
        "dax",
        [
            f"{VAR_A} {VAR_B} RETURN a * b",
            f"{VAR_A} {VAR_B} RETURN DIVIDE(a, b)",
            f"{VAR_A} {VAR_B} RETURN a - c",  # a name that is no variable
            f"{VAR_A} VAR b = [Other Measure] RETURN a - b",
            f"{VAR_A} VAR b = SUM(Sales[amount]) RETURN a - b",
            # a second CALCULATE argument is a filter this rule does not read
            'VAR a = CALCULATE(SUMX(FILTER(Sales, Sales[kind]="A"), Sales[amount]), '
            "ALL(Sales)) RETURN a",
            # another table's column in the condition, or summed
            'VAR a = SUMX(FILTER(Sales, Product[color]="red"), Sales[amount]) RETURN a',
            'VAR a = SUMX(FILTER(Sales, Sales[kind]="A"), Product[price]) RETURN a',
            # another table than the fact
            'VAR a = SUMX(FILTER(Product, Product[color]="red"), Product[price]) '
            'VAR b = SUMX(FILTER(Product, Product[color]="blue"), Product[price]) '
            "RETURN a - b",
        ],
    )
    def test_no_match(self, dax):
        assert match_filtered_iterator_sum(dax, "Sales") is None

    def test_a_sign_inside_a_text_value_is_not_an_operator(self):
        dax = 'SUMX(FILTER(Sales, Sales[kind] = "A - B"), Sales[amount])'
        assert match_filtered_iterator_sum(dax, "Sales") is None  # one term

    def test_a_condition_that_does_not_translate_is_a_gap_not_a_dropped_filter(self):
        dax = (
            'VAR a = SUMX(FILTER(Sales, CONTAINSSTRING(Sales[kind], "A")), Sales[amount]) '
            f"{VAR_B} RETURN a - b"
        )
        result = _translate(dax)
        assert not result.is_translatable
        assert "FILTER condition" in result.skip_reason


def test_the_view_gets_the_measure_blank_as_zero():
    """Through the pipeline, as the generator runs it: the emitted measure is NULL only when
    both sides are, so a group with no ``B`` rows shows its ``A`` value as Power BI does."""
    import yaml

    from src.services.tools.metric_view_utils.mquery_parser import MQueryParser
    from src.services.tools.metric_view_utils.pipeline import MetricViewPipeline

    pipeline = MetricViewPipeline(
        mapping=[
            {
                "measure_name": "Net",
                "original_name": "Net",
                "dax_expression": NET,
                "proposed_allocation": "Sales",
            }
        ],
        mquery_tables=MQueryParser().parse_json(
            [
                {
                    "table_name": "Sales",
                    "transpiled_sql": "SELECT kind, region, SUM(amount) AS amount "
                    "FROM cat.sch.sales GROUP BY kind, region",
                    "validation_passed": "Yes",
                }
            ]
        ),
        config={},
    )
    pipeline.run()
    doc = yaml.safe_load(pipeline.emit_all_yaml(catalog="tgt", schema="ucmv")["Sales"])
    [net] = [m for m in doc["measures"] if m["name"] == "net"]
    a = "SUM(source.amount) FILTER (WHERE kind = 'A')"
    b = "SUM(source.amount) FILTER (WHERE kind = 'B')"
    assert net["expr"] == _combined(a, "-", b)
