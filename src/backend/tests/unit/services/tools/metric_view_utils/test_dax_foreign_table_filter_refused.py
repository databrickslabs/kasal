"""A filter on another table's column is a gap, never the view's own column.

``Plan[Kind] = "A"`` inside ``CALCULATE([Total Amount], ...)`` where ``Total
Amount`` is a measure over ``Plan`` used to translate to ``source.kind = 'A'``
against the view's own fact. The fact then carried different rows (the planning
table holds members the actuals fact does not), so the measure was reported
with silently wrong values. A qualifier that is neither the view's table nor a
dimension / fact join the view knows about must make the condition untranslatable.
"""

import pytest

from src.services.tools.metric_view_utils.dax_translator import DaxTranslator

RESOLUTIONS = {"Total Amount": {"base_expr": "SUM(source.amount)", "base_filters": []}}


def _translator(**extra):
    cfg = {"measure_resolutions": RESOLUTIONS, "model_tables": ["Sales", "Plan"]}
    cfg.update(extra)
    return DaxTranslator(cfg)


def _translate(dax: str, trivial_only: bool = False):
    return _translator().translate(
        {"measure_name": "m", "dax_expression": dax, "original_name": "m"},
        "Sales",
        trivial_only=trivial_only,
    )


class TestForeignTableConditionRefused:
    def test_foreign_qualifier_in_comparison_is_refused(self):
        assert _translator()._dax_condition_to_sql('Plan[Kind] = "A"', "Sales") == ""

    def test_foreign_qualifier_in_in_list_is_refused(self):
        t = _translator()
        assert (
            t._translate_single_condition('Plan[Kind] in {"A", "B"}', "Sales") is None
        )

    def test_foreign_qualifier_in_or_arm_is_refused(self):
        cond = 'Plan[Kind] = "A" || Sales[Kind] = "B"'
        assert _translator()._dax_condition_to_sql(cond, "Sales") == ""

    def test_same_table_qualifier_still_translates(self):
        sql = _translator()._dax_condition_to_sql('Sales[Kind] = "A"', "Sales")
        assert sql == "source.Kind = 'A'"

    def test_bare_column_still_translates(self):
        sql = _translator()._dax_condition_to_sql('[Kind] = "A"', "Sales")
        assert sql == "source.Kind = 'A'"

    def test_known_dimension_qualifier_is_not_refused(self):
        t = _translator(
            dim_alias_map={"Calendar": "cal"}, model_tables=["Sales", "Calendar"]
        )
        assert t._dax_condition_to_sql("Calendar[Year] = 2024", "Sales") != ""

    def test_qualifier_outside_the_model_keeps_same_fact_reading(self):
        t = DaxTranslator({"model_tables": ["Sales", "Plan"]})
        assert t._dax_condition_to_sql('T[Kind] = "A"', "Sales") == "source.Kind = 'A'"

    def test_without_model_tables_nothing_is_refused(self):
        t = DaxTranslator({})
        assert (
            t._dax_condition_to_sql('Plan[Kind] = "A"', "Sales") == "source.Kind = 'A'"
        )


class TestForeignTableMeasureNotTranslated:
    @pytest.mark.parametrize("trivial_only", [False, True])
    def test_divide_of_calculates_filtered_on_other_table(self, trivial_only):
        dax = (
            'Divide(CALCULATE([Total Amount], Plan[Kind] = "K2", Plan[Ver] = "B000"),'
            ' CALCULATE([Total Amount], Plan[Kind] = "K1", Plan[Ver] = "B000"), BLANK())'
        )
        t = _translate(dax, trivial_only=trivial_only)
        assert t.sql_expr is None
        assert t.is_translatable is False

    @pytest.mark.parametrize("trivial_only", [False, True])
    def test_calculate_measure_ref_filtered_on_other_table(self, trivial_only):
        dax = 'CALCULATE([Total Amount], Plan[Kind] = "K1")'
        t = _translate(dax, trivial_only=trivial_only)
        assert t.sql_expr is None

    def test_same_table_calculate_measure_ref_still_translates(self):
        dax = 'CALCULATE([Total Amount], Sales[Kind] = "K1")'
        t = _translate(dax)
        assert t.sql_expr is not None
        assert "source.Kind = 'K1'" in t.sql_expr
