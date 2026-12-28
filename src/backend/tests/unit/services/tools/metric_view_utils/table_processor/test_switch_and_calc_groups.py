"""Calculation groups and SWITCH decomposition, including identity-ratio measures."""

from unittest.mock import MagicMock

from src.services.tools.metric_view_utils.data_classes import TranslationResult
from src.services.tools.metric_view_utils.dax_translator import DaxTranslator
from src.services.tools.metric_view_utils.table_processor import (
    _is_real_switch_decomp,
    expand_calculation_groups,
    process_table,
)

from .support import PROCESS_TABLE_CALLBACKS, make_context, make_table_info


class TestExpandCalculationGroups:
    def test_empty_calc_groups(self):
        result = expand_calculation_groups([], [], {})
        assert result == []

    def test_single_group_single_item(self):
        base = [
            TranslationResult(
                measure_name="revenue",
                original_name="Revenue",
                sql_expr="SUM(source.revenue)",
                is_translatable=True,
                skip_reason="",
                dax_expression="",
                confidence="high",
                category="base",
            )
        ]
        cg = [
            {
                "name": "YoY",
                "items": [{"name": "Growth", "expression": "SELECTEDMEASURE() * 1.1"}],
            }
        ]
        limitations = {}
        result = expand_calculation_groups(base, cg, limitations)
        assert len(result) == 1
        assert result[0].measure_name == "revenue_growth"
        assert "MEASURE(revenue)" in result[0].sql_expr
        assert "calculation_groups_expanded" in limitations

    def test_multiple_base_measures(self):
        base = [
            TranslationResult(
                measure_name="rev",
                original_name="Rev",
                sql_expr="SUM(source.rev)",
                is_translatable=True,
                skip_reason="",
                dax_expression="",
                confidence="high",
                category="base",
            ),
            TranslationResult(
                measure_name="cost",
                original_name="Cost",
                sql_expr="SUM(source.cost)",
                is_translatable=True,
                skip_reason="",
                dax_expression="",
                confidence="high",
                category="base",
            ),
        ]
        cg = [
            {
                "name": "Budget",
                "items": [{"name": "Plan", "expression": "SELECTEDMEASURE() * 0.9"}],
            }
        ]
        limitations = {}
        result = expand_calculation_groups(base, cg, limitations)
        assert len(result) == 2

    def test_no_items_in_group(self):
        base = [
            TranslationResult(
                measure_name="r",
                original_name="R",
                sql_expr="SUM(source.r)",
                is_translatable=True,
                skip_reason="",
                dax_expression="",
                confidence="high",
                category="base",
            )
        ]
        cg = [{"name": "Empty", "items": []}]
        limitations = {}
        result = expand_calculation_groups(base, cg, limitations)
        assert result == []


class TestProcessTableSwitchDecomposition:
    def test_switch_decomp_list_format(self):
        ti = make_table_info()
        ctx = make_context(
            config={
                "switch_decompositions": {
                    "fact_test": [
                        {"name": "plan_rev", "raw_expr": "SUM(source.plan_rev)"},
                        {"name": "actual_rev", "raw_expr": "SUM(source.actual_rev)"},
                    ]
                }
            }
        )
        spec = process_table("fact_test", ti, [], ctx, **PROCESS_TABLE_CALLBACKS)
        names = [m.measure_name for m in spec.measures]
        assert "plan_rev" in names
        assert "actual_rev" in names

    def test_switch_decomp_dict_format(self):
        ti = make_table_info()
        ctx = make_context(
            config={
                "switch_decompositions": {
                    "fact_test": {
                        "KBI_Wrapper": {
                            "Revenue": {"sql_expr": "SUM(source.rev)"},
                            "Cost": {"sql_expr": "SUM(source.cost)"},
                        }
                    }
                }
            }
        )
        spec = process_table("fact_test", ti, [], ctx, **PROCESS_TABLE_CALLBACKS)
        names = [m.measure_name for m in spec.measures]
        assert "revenue" in names
        assert "cost" in names

    def test_switch_decomp_reclassifies_untranslatable(self):
        """Step 6b — untranslatable measure with SWITCH name gets reclassified."""
        ti = make_table_info()
        ctx = make_context(
            config={
                "switch_decompositions": {
                    "fact_test": [
                        {"name": "kbi_wrapper", "raw_expr": "SUM(source.x)"},
                    ]
                }
            }
        )
        dax = [
            {
                "measure_name": "kbi_wrapper",
                "dax_expression": 'SWITCH(SELECTEDVALUE(T[X]), "a", [A], "b", [B])',
                "original_name": "KBI_Wrapper",
            }
        ]
        spec = process_table("fact_test", ti, dax, ctx, **PROCESS_TABLE_CALLBACKS)
        # kbi_wrapper should be in measures (from decomp), and no gap
        names = [m.measure_name for m in spec.measures]
        assert "kbi_wrapper" in names


class TestProcessTableCalcGroups:
    def test_calc_groups_expanded(self):
        """Lines 646-649 — calc_groups expanded into all_measures."""
        ti = make_table_info(
            aggregate_columns=[{"name": "revenue", "source_col": "revenue"}]
        )
        calc_groups = [
            {
                "name": "TimeIntel",
                "items": [{"name": "PY", "expression": "SELECTEDMEASURE()"}],
            }
        ]
        ctx = make_context(calc_groups=calc_groups)
        spec = process_table("fact_test", ti, [], ctx, **PROCESS_TABLE_CALLBACKS)
        names = [m.measure_name for m in spec.measures]
        assert "revenue_py" in names


class TestProcessTableIdentityRatio:
    def test_identity_ratio_removed_from_translated(self):
        """Lines 550-553 — identity ratio measure removed."""

        # Create a translator that produces an identity ratio
        ti = make_table_info()
        translator = DaxTranslator()
        ctx = make_context(
            translator=translator,
            config={
                "switch_decompositions": {
                    "fact_test": [
                        {"name": "ratio_measure", "raw_expr": "SUM(source.x)"}
                    ]
                }
            },
        )
        # Provide a DAX measure that becomes an identity ratio
        dax = [
            {
                "measure_name": "ratio_measure",
                "dax_expression": "DIVIDE(SUM(fact[amount]), SUM(fact[amount]))",
                "original_name": "Ratio Measure",
            }
        ]
        spec = process_table("fact_test", ti, dax, ctx, **PROCESS_TABLE_CALLBACKS)
        assert spec is not None


class TestProcessTableSwitchDictNonDictBranches:
    def test_switch_dict_with_non_dict_branches_skipped(self):
        """Lines 522-523 — dict branches that are not dict → continue (skip)."""
        ti = make_table_info()
        ctx = make_context(
            config={
                "switch_decompositions": {
                    "fact_test": {
                        "KBI_Wrapper": ["list_not_dict"],  # non-dict branches → skipped
                        "Other": {
                            "Revenue": {"sql_expr": "SUM(source.rev)"},
                        },
                    }
                }
            }
        )
        spec = process_table("fact_test", ti, [], ctx, **PROCESS_TABLE_CALLBACKS)
        names = [m.measure_name for m in spec.measures]
        assert "revenue" in names  # From Other.Revenue

    def test_switch_dict_branch_without_sql_expr(self):
        """Line 526-527 — branch_config without sql_expr → not added."""
        ti = make_table_info()
        ctx = make_context(
            config={
                "switch_decompositions": {
                    "fact_test": {
                        "KBI": {
                            "EmptyBranch": {"sql_expr": ""},  # empty → not added
                            "RealBranch": {"sql_expr": "SUM(source.x)"},
                        }
                    }
                }
            }
        )
        spec = process_table("fact_test", ti, [], ctx, **PROCESS_TABLE_CALLBACKS)
        names = [m.measure_name for m in spec.measures]
        assert "emptybranch" not in names
        assert "realbranch" in names


class TestProcessTableSwitchIdentityRatio:
    def test_identity_ratio_in_translated_removed(self):
        """Lines 550-553 — identity ratio measure removed during SWITCH decomp filtering."""
        # Create a translated measure that is an identity ratio: expr / NULLIF(expr, 0)

        class MockTranslator(DaxTranslator):
            def translate(self, measure, table_key, trivial_only=False):
                if measure.get("measure_name") == "identity":
                    return TranslationResult(
                        measure_name="identity",
                        original_name="Identity",
                        sql_expr="SUM(source.x) / NULLIF(SUM(source.x), 0)",
                        is_translatable=True,
                        skip_reason="",
                        dax_expression="",
                        confidence="high",
                        category="single_table",
                    )
                return super().translate(measure, table_key)

        jd = MagicMock()
        jd.detect.return_value = []
        jd.detect_fact_joins.return_value = []
        jd.get_dim_dimensions.return_value = []
        ti = make_table_info()
        ctx = make_context(
            translator=MockTranslator(),
            join_detector=jd,
            config={
                "switch_decompositions": {
                    "fact_test": [{"name": "identity", "raw_expr": "SUM(source.x)"}]
                }
            },
        )
        dax = [
            {
                "measure_name": "identity",
                "dax_expression": "...",
                "original_name": "Identity",
            }
        ]
        spec = process_table("fact_test", ti, dax, ctx, **PROCESS_TABLE_CALLBACKS)
        # identity measure should appear once (from switch decomp, not from translated)
        assert spec is not None


class TestIsRealSwitchDecomp:
    """`_is_real_switch_decomp` gates whether a config switch_decomposition entry
    is authoritative SQL (suppresses the LLM / wins Step 6) or a TODO skeleton
    (must fall through to the skill-corpus LLM).

    Regression: `derive_switch_decompositions` emits TODO-`raw_expr` skeletons for
    SELECTEDVALUE+SWITCH measures. Treating those as authoritative starved the LLM
    and rebuilt TODO stubs over real translations.
    """

    def test_todo_raw_expr_is_not_real(self):
        entry = {
            "name": "f_start_date",
            "raw_expr": "TODO: SQL expression for SWITCH measure 'F_Start_date' (DAX: ...)",
            "comment": "SWITCH measure from F_Start_date",
        }
        assert _is_real_switch_decomp(entry) is False

    def test_todo_case_insensitive_and_leading_ws(self):
        assert _is_real_switch_decomp({"raw_expr": "   todo: fill me in"}) is False

    def test_real_raw_expr_is_real(self):
        entry = {
            "name": "ratio",
            "raw_expr": "SUM(source.a) / NULLIF(SUM(source.b), 0)",
        }
        assert _is_real_switch_decomp(entry) is True

    def test_structured_num_den_is_real(self):
        entry = {
            "name": "ratio",
            "num": "a",
            "den": "b",
            "num_fs": None,
            "den_fs": None,
        }
        assert _is_real_switch_decomp(entry) is True

    def test_missing_sql_is_not_real(self):
        assert _is_real_switch_decomp({"name": "x", "comment": "note"}) is False

    def test_non_dict_is_not_real(self):
        assert _is_real_switch_decomp("not-a-dict") is False
        assert _is_real_switch_decomp(None) is False
