"""PipelineConfigGeneratorTool measure enrichment: SWITCH decomposition, re-homing, the DAX-quality guard and cross-fact detection."""

import re

from src.services.tools.pipeline_config_generator_tool import (
    PipelineConfigGeneratorTool,
)
from src.services.tools.pipeline_config_generator_utils.dax_enrichment import (
    enrich_config_from_dax,
)
from src.services.tools.pipeline_config_generator_utils.warehouse_enrichment import (
    detect_cross_fact_merge,
)


class TestEnrichSwitchDecompNoListCollision:
    """Regression: enrich_config_from_dax must not index a list with a str.

    build_config's derive_switch_decompositions writes a LIST per table; the
    enrichment writes a DICT. When both target the same table the old code did
    list[measure_name] = ... → 'list indices must be integers or slices, not str'.
    """

    # DAX shaped for the enrich regex: SWITCH(TRUE(), <cond>, <expr>, ...) at end,
    # with SELECTEDVALUE(table[col]) = "value" conditions so branch names extract.
    SWITCH_DAX = (
        "SWITCH(TRUE(), "
        'SELECTEDVALUE(Sel[Name]) = "Absolute", [M1], '
        'SELECTEDVALUE(Sel[Name]) = "Variance", [M2])'
    )

    def test_no_crash_when_table_already_a_list(self):
        config = {
            "filter_sets": {},
            "switch_decompositions": {
                "T": [{"name": "m1", "raw_expr": "TODO"}]
            },  # list from build_config
            "measure_resolutions": {},
        }
        measures = [
            {"measure_name": "m1", "table_name": "T", "expression": self.SWITCH_DAX}
        ]
        # Must not raise
        enrich_config_from_dax(config, measures)
        assert isinstance(config["switch_decompositions"]["T"], list)  # list preserved

    def test_dict_form_still_populated_for_new_table(self):
        config = {
            "filter_sets": {},
            "switch_decompositions": {},
            "measure_resolutions": {},
        }
        measures = [
            {"measure_name": "m1", "table_name": "NewT", "expression": self.SWITCH_DAX}
        ]
        enrich_config_from_dax(config, measures)
        entry = config["switch_decompositions"].get("NewT")
        assert isinstance(entry, dict) and "m1" in entry


class TestMeasureReHoming:
    """A measure defined on a measure-holder table must be allocated to the
    fact table(s) its DAX references, not left on the (dataless) holder."""

    def _cfg(self, *facts):
        return {"fact_join_map": {f: {} for f in facts}}

    def test_holder_measure_rehomed_to_referenced_fact(self):
        measures = [
            {
                "measure_name": "CFR %",
                "table_name": "C_Measure_Table_SL",  # holder, not a fact
                "expression": "DIVIDE(SUM(fact_iom05[cfr_num]), SUM(fact_iom05[cfr_den]))",
            }
        ]
        out = PipelineConfigGeneratorTool._build_ucmv_measures(
            measures,
            admin_tables={"fact_iom05": {}, "C_Measure_Table_SL": {}},
            config=self._cfg("fact_iom05"),
        )
        assert out[0]["proposed_allocation"] == "fact_iom05"
        assert out[0]["all_allocations"] == [{"table": "fact_iom05", "role": "primary"}]

    def test_cross_fact_measure_gets_primary_and_secondary(self):
        measures = [
            {
                "measure_name": "Ratio",
                "table_name": "C_Measure_Table",
                "expression": "DIVIDE(SUM(Fact_A[x]), SUM(Fact_B[y]))",
            }
        ]
        out = PipelineConfigGeneratorTool._build_ucmv_measures(
            measures,
            admin_tables={"Fact_A": {}, "Fact_B": {}, "C_Measure_Table": {}},
            config=self._cfg("Fact_A", "Fact_B"),
        )
        assert out[0]["all_allocations"] == [
            {"table": "Fact_A", "role": "primary"},
            {"table": "Fact_B", "role": "secondary"},
        ]

    def test_measure_on_own_fact_stays_primary(self):
        measures = [
            {
                "measure_name": "Amount",
                "table_name": "fact_iom35",
                "expression": "SUM(fact_iom35[amt])",
            }
        ]
        out = PipelineConfigGeneratorTool._build_ucmv_measures(
            measures,
            admin_tables={"fact_iom35": {}},
            config=self._cfg("fact_iom35"),
        )
        assert out[0]["proposed_allocation"] == "fact_iom35"
        assert out[0]["all_allocations"] == [{"table": "fact_iom35", "role": "primary"}]

    def test_no_known_fact_referenced_falls_back_to_home(self):
        measures = [
            {
                "measure_name": "Const",
                "table_name": "C_Measure_Table",
                "expression": "1 + 1",
            }
        ]
        out = PipelineConfigGeneratorTool._build_ucmv_measures(
            measures,
            admin_tables={"C_Measure_Table": {}},
            config=self._cfg("fact_iom05"),
        )
        # No fact referenced → left on home table, no all_allocations key.
        assert out[0]["proposed_allocation"] == "C_Measure_Table"
        assert "all_allocations" not in out[0]

    def test_quoted_table_name_ref_resolves(self):
        measures = [
            {
                "measure_name": "Q",
                "table_name": "Holder",
                "expression": "SUM('Fact Sales'[amt])",
            }
        ]
        out = PipelineConfigGeneratorTool._build_ucmv_measures(
            measures,
            admin_tables={"Fact Sales": {}, "Holder": {}},
            config=self._cfg("Fact Sales"),
        )
        assert out[0]["proposed_allocation"] == "Fact Sales"

    def test_no_config_preserves_legacy_behaviour(self):
        # Without fact_join_map, no re-homing — original table_name passthrough.
        out = PipelineConfigGeneratorTool._build_ucmv_measures(
            [{"measure_name": "m1", "table_name": "F", "expression": "SUM(F[x])"}]
        )
        assert out[0]["proposed_allocation"] == "F"
        assert "all_allocations" not in out[0]


class TestDaxQualityGuard:
    """The DAX-quality guard classifies a run as degraded when few measures carry
    real DAX. Tested as a focused unit on the quality heuristic."""

    @staticmethod
    def _quality(ms):
        # mirrors the guard's _dax_quality logic
        total = len(ms)
        with_real = sum(
            1
            for m in ms
            if len((m.get("expression") or "").strip()) > 20
            and not re.fullmatch(r"[\w ]+", (m.get("expression") or "").strip() or "x")
        )
        return with_real, total

    @staticmethod
    def _is_degraded(with_real, total):
        return total >= 20 and with_real < max(1, total // 4)

    def test_bare_columns_flagged_degraded(self):
        bare = [{"expression": "bic_csubkbi"} for _ in range(40)]
        w, t = self._quality(bare)
        assert w == 0
        assert self._is_degraded(w, t) is True

    def test_real_dax_not_degraded(self):
        good = [
            {"expression": 'CALCULATE(SUM(T[v]), T[ver]="0000")'} for _ in range(40)
        ]
        w, t = self._quality(good)
        assert w == 40
        assert self._is_degraded(w, t) is False

    def test_small_model_not_flagged(self):
        # <20 measures: never flagged (threshold guards against tiny/edge models)
        few = [{"expression": "bic_csubkbi"} for _ in range(5)]
        w, t = self._quality(few)
        assert self._is_degraded(w, t) is False

    def test_mixed_above_quarter_not_degraded(self):
        ms = [
            {"expression": 'CALCULATE(SUM(T[v]), T[x]="0000")'} for _ in range(15)
        ] + [{"expression": "bic_csubkbi"} for _ in range(25)]
        w, t = self._quality(ms)
        assert w == 15 and t == 40
        assert self._is_degraded(w, t) is False  # 15 >= 40//4 (10)


class TestDetectCrossFactMerge:
    """P3 gate: deterministic cross-fact detection (no warehouse, no LLM)."""

    def test_no_relationships_returns_empty(self):
        assert detect_cross_fact_merge([]) == []

    def test_single_fact_returns_empty(self):
        rels = [
            {
                "from_table": "DimDate",
                "to_table": "FactA",
                "from_cardinality": "one",
                "to_cardinality": "many",
            }
        ]
        assert detect_cross_fact_merge(rels) == []

    def test_two_facts_sharing_dim_detected(self):
        rels = [
            {
                "from_table": "DimDate",
                "to_table": "FactA",
                "from_cardinality": "one",
                "to_cardinality": "many",
            },
            {
                "from_table": "DimDate",
                "to_table": "FactB",
                "from_cardinality": "one",
                "to_cardinality": "many",
            },
        ]
        assert set(detect_cross_fact_merge(rels)) == {"FactA", "FactB"}

    def test_two_facts_no_shared_dim_returns_empty(self):
        rels = [
            {
                "from_table": "DimX",
                "to_table": "FactA",
                "from_cardinality": "one",
                "to_cardinality": "many",
            },
            {
                "from_table": "DimY",
                "to_table": "FactB",
                "from_cardinality": "one",
                "to_cardinality": "many",
            },
        ]
        assert detect_cross_fact_merge(rels) == []
