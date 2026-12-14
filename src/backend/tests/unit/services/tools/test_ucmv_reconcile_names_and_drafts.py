"""What the reconciliation compares: only deployed views, by their qualified names, and never a
draft mapping. Made-up names and fake executors (no network, no warehouse)."""

import json

import pandas as pd

from src.services.tools.metric_view_utils.reconciliation.loop import LoopResult
from src.services.tools.ucmv_iterative_recon import _final_mappings, _fitting_given
from src.services.tools.ucmv_reconciliation_tool import UCMVReconciliationTool

MAPPING_YAML = """
ucmv_table: cat.sch.fact_sc
pbi_semantic_model_id: model-1
pbi_fact_table: Fact_Yield
pbi_workspace_id: ws-1
time_dimension:
  grain: month
  ucmv:
    mode: column
    name: period_key
  pbi_column: period_key
  pbi_table: Dim_Period
default_dimension: country
dimensions:
  country:
    ucmv_column: country_group
    pbi_dim_table: Dim_Geography
    pbi_dim_column: country
measures:
- ucmv_measure: sweetener_yield_bp
  pbi_kind: direct
  pbi_measure: Yield_Measure_BP
"""


class _RecordingSQL:
    """UCMV-side executor: returns the same frame for every statement and keeps the statements."""

    def __init__(self, df):
        self._df = df
        self.statements = []

    def execute(self, sql):
        self.statements.append(sql)
        return self._df.copy(), None


class _FakePBI:
    def __init__(self, df):
        self._df = df

    def execute(self, model_id, dax):
        return self._df.copy(), None


def _frames():
    ucmv_df = pd.DataFrame(
        [{"country": "AT", "period": "2025001", "sweetener_yield_bp": 0.997}]
    )
    pbi_df = pd.DataFrame(
        [
            {
                "Dim_Geography[country]": "AT",
                "Dim_Period[period_key]": "2025001",
                "sweetener_yield_bp": 0.997,
            }
        ]
    )
    return ucmv_df, pbi_df


def test_calendar_probe_describes_the_view_by_its_qualified_name(monkeypatch):
    # The mapping is filed under the PBI table name, which is no view in the warehouse.
    ucmv_df, pbi_df = _frames()
    sql = _RecordingSQL(ucmv_df)
    tool = UCMVReconciliationTool()
    monkeypatch.setattr(tool, "_build_sql_executor", lambda *a, **k: sql)
    monkeypatch.setattr(tool, "_build_pbi_executor", lambda *a, **k: _FakePBI(pbi_df))

    data = json.loads(
        tool._run(
            mappings_json=json.dumps({"Fact_B": MAPPING_YAML}),
            warehouse_id="wh-1",
            reference_years=[2025],
            dimension_values=["AT"],
        )
    )

    assert "Fact_B" in data["views"]
    describes = [s for s in sql.statements if s.startswith("DESCRIBE")]
    assert describes, "the calendar probe should describe the deployed view"
    for statement in describes:
        assert "`cat`.`sch`.`fact_sc`" in statement
        assert "Fact_B" not in statement


def test_a_bare_view_name_is_refused_before_any_query(monkeypatch):
    ucmv_df, pbi_df = _frames()
    sql = _RecordingSQL(ucmv_df)
    tool = UCMVReconciliationTool()
    monkeypatch.setattr(tool, "_build_sql_executor", lambda *a, **k: sql)
    monkeypatch.setattr(tool, "_build_pbi_executor", lambda *a, **k: _FakePBI(pbi_df))
    bare = MAPPING_YAML.replace("cat.sch.fact_sc", "fact_sc")

    data = json.loads(
        tool._run(
            mappings_json=json.dumps({"Fact_B": bare}),
            warehouse_id="wh-1",
            reference_years=[2025],
            dimension_values=["AT"],
        )
    )

    view = data["views"]["Fact_B"]
    assert view["status"] == "not_compared"
    assert "catalog.schema.view" in view["reason"]
    assert sql.statements == []


def test_final_mappings_list_only_views_that_deployed():
    result = LoopResult(
        final_yaml={"kept": "yaml", "refused": "yaml", "unsent": "yaml"},
        best_by_view={"kept": {"cycle": 1}},
        final_failures={
            "refused": "error: the warehouse refused the definition",
            "unsent": "skipped: no measure to send",
        },
        stop_reason="max_cycles",
    )
    cycle_mappings = [
        {"kept": {"binding": {}}, "refused": {"binding": {}}, "unsent": {"binding": {}}}
    ]

    assert set(_final_mappings(result, cycle_mappings)) == {"kept"}


def test_a_generator_draft_is_never_fitted_as_a_comparison_mapping():
    draft = (
        "binding:\n  ucmv: multi_fact_a_b\n  pbi_fact_table: TODO\n" "measures: []\n"
    )
    fitting, unfit = _fitting_given(
        {"multi_fact_a_b": draft}, {"multi_fact_a_b": "version: 1\n"}
    )

    assert fitting == {}
    assert "draft" in unfit["multi_fact_a_b"]


def test_a_mapping_text_with_its_pbi_fact_filled_in_is_still_taken():
    filled = "binding:\n  ucmv_table: cat.sch.view_a\n  pbi_fact_table: Fact_A\n"
    fitting, unfit = _fitting_given({"view_a": filled}, {"view_a": "version: 1\n"})

    assert fitting == {"view_a": filled}
    assert unfit == {}
