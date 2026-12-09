"""Tests for UCMVReconciliationTool — orchestration + output shape only.

Executors are mocked; there is NO live network. The deterministic query building
and comparison are covered in
``metric_view_utils/test_reconciliation_core.py``.
"""

import json

import pandas as pd

from src.services.tools.ucmv_reconciliation_tool import UCMVReconciliationTool

MAPPING_YAML = """
ucmv_table: cat.sch.fact_sc
pbi_semantic_model_id: model-123
pbi_fact_table: Fact_SC
pbi_workspace_id: ws-1
time_dimension:
  grain: month
  ucmv:
    mode: column
    name: fiscper
  pbi_column: fiscper
  pbi_table: C_Dim_calendar
default_dimension: country
dimensions:
  country:
    ucmv_column: country_group
    pbi_dim_table: C_Dim_Geography
    pbi_dim_column: country
measures:
- ucmv_measure: sweetener_yield_bp
  pbi_kind: direct
  pbi_measure: Sweetner_Yeild_BP
- ucmv_measure: pet_yield_bp
  pbi_kind: direct
  pbi_measure: PET_Yeild_BP
"""


class _FakeSQL:
    """UCMV-side executor: ``execute(sql) -> (df, err)``."""

    def __init__(self, df):
        self._df = df

    def execute(self, sql):
        return self._df.copy(), None


class _FakePBI:
    """PBI-side executor: ``execute(model_id, dax) -> (df, err)``."""

    def __init__(self, df):
        self._df = df

    def execute(self, model_id, dax):
        return self._df.copy(), None


def test_initialization():
    tool = UCMVReconciliationTool()
    assert tool.name == "UCMV Reconciliation"


def test_dry_run_builds_queries_without_network():
    tool = UCMVReconciliationTool()
    result = tool._run(
        mapping=MAPPING_YAML,
        reference_years=[2025],
        dimension_values=["AT"],
        dry_run=True,
    )
    data = json.loads(result)
    view = data["views"]["cat.sch.fact_sc"]
    assert view["dry_run"] is True
    assert "SELECT" in view["ucmv_sql"]
    # pbi_dax["direct"] is a LIST of queries (one per extra_filter group).
    assert isinstance(view["pbi_dax"]["direct"], list)
    assert any("SUMMARIZECOLUMNS" in q for q in view["pbi_dax"]["direct"])
    assert set(view["measures"]) == {"sweetener_yield_bp", "pet_yield_bp"}


# Mapping with two raw_column measures on the SAME column but DIFFERENT
# extra_filters (the actual_value/budget_value shape) — they must NOT share one
# query, or both would collapse to the same unfiltered value.
MAPPING_TWO_FILTERS = """
ucmv_table: cat.sch.fact_sc
pbi_semantic_model_id: model-123
pbi_fact_table: Fact_SC
pbi_workspace_id: ws-1
time_dimension:
  grain: month
  ucmv:
    mode: column
    name: fiscper
  pbi_column: fiscper
  pbi_table: C_Dim_calendar
default_dimension: country
dimensions:
  country:
    ucmv_column: country_group
    pbi_dim_table: C_Dim_Geography
    pbi_dim_column: country
measures:
- ucmv_measure: actual_value
  pbi_kind: raw_column
  pbi_column: Fact_SC[value]
  extra_filter:
  - table: Fact_SC
    column: bic_chversion
    values: ['0000']
- ucmv_measure: budget_value
  pbi_kind: raw_column
  pbi_column: Fact_SC[value]
  extra_filter:
  - table: Fact_SC
    column: bic_chversion
    values: ['B000']
"""


def test_dry_run_splits_distinct_extra_filters_into_separate_queries():
    """Regression: actual_value ('0000') and budget_value ('B000') must land in
    SEPARATE direct queries, each carrying its own TREATAS filter — never one
    filterless query that collapses both to the unfiltered total."""
    tool = UCMVReconciliationTool()
    data = json.loads(
        tool._run(
            mapping=MAPPING_TWO_FILTERS,
            reference_years=[2025],
            dimension_values=["AT"],
            dry_run=True,
        )
    )
    direct = data["views"]["cat.sch.fact_sc"]["pbi_dax"]["direct"]
    assert len(direct) == 2  # one query per distinct extra_filter
    joined = "\n".join(direct)
    assert "0000" in joined and "B000" in joined
    # each query filters its own version and neither mixes the two
    q0000 = next(q for q in direct if "0000" in q)
    qb000 = next(q for q in direct if "B000" in q)
    assert "B000" not in q0000
    assert "0000" not in qb000
    assert "bic_chversion" in q0000


def test_missing_mapping_errors():
    tool = UCMVReconciliationTool()
    data = json.loads(tool._run(reference_years=[2025]))
    assert "error" in data


def test_missing_warehouse_errors(monkeypatch):
    tool = UCMVReconciliationTool()
    # Non-dry-run without warehouse_id -> per-view error.
    data = json.loads(
        tool._run(mapping=MAPPING_YAML, reference_years=[2025], dimension_values=["AT"])
    )
    assert data["views"]["cat.sch.fact_sc"]["error"] == "warehouse_id is required"


def test_reconcile_with_mocked_executors(monkeypatch):
    ucmv_df = pd.DataFrame(
        [
            {
                "country": "AT",
                "period": "2025001",
                "sweetener_yield_bp": 0.997,
                "pet_yield_bp": 1.0,
            },
            {
                "country": "AT",
                "period": "2025002",
                "sweetener_yield_bp": 0.5,
                "pet_yield_bp": 2.0,
            },
        ]
    )
    # PBI: sweetener matches both periods; pet mismatches period 2025002.
    pbi_df = pd.DataFrame(
        [
            {
                "C_Dim_Geography[country]": "AT",
                "C_Dim_calendar[fiscper]": "2025001",
                "sweetener_yield_bp": 0.997,
                "pet_yield_bp": 1.0,
            },
            {
                "C_Dim_Geography[country]": "AT",
                "C_Dim_calendar[fiscper]": "2025002",
                "sweetener_yield_bp": 0.5,
                "pet_yield_bp": 9.0,
            },
        ]
    )

    tool = UCMVReconciliationTool()
    monkeypatch.setattr(tool, "_build_sql_executor", lambda *a, **k: _FakeSQL(ucmv_df))
    monkeypatch.setattr(tool, "_build_pbi_executor", lambda *a, **k: _FakePBI(pbi_df))

    result = tool._run(
        mapping=MAPPING_YAML,
        warehouse_id="wh-1",
        reference_years=[2025],
        dimension_values=["AT"],
    )
    data = json.loads(result)
    view = data["views"]["cat.sch.fact_sc"]

    assert view["measures"]["sweetener_yield_bp"]["pct_aligned"] == 100.0
    assert view["measures"]["pet_yield_bp"]["pct_aligned"] == 50.0
    assert view["measures"]["pet_yield_bp"]["cells_total"] == 2
    assert view["measures"]["pet_yield_bp"]["cells_aligned"] == 1
    # A mismatch is sampled for the failing measure.
    samples = view["measures"]["pet_yield_bp"]["sample_mismatches"]
    assert len(samples) == 1
    assert samples[0]["period"] == "2025002"
    assert samples[0]["pbi_value"] == 9.0
    # Classification present.
    assert "classification" in view["measures"]["pet_yield_bp"]

    assert view["summary"]["measures_at_100"] == 1
    assert view["summary"]["total_measures"] == 2
    assert data["overall"]["measures_at_100"] == 1
    assert data["overall"]["total_measures"] == 2
    assert 0.0 <= data["overall"]["overall_cell_pct"] <= 100.0


def test_dimension_discovery_when_values_omitted(monkeypatch):
    ucmv_df = pd.DataFrame(
        [
            {
                "country": "AT",
                "period": "2025001",
                "sweetener_yield_bp": 1.0,
                "pet_yield_bp": 1.0,
            }
        ]
    )

    class _DiscoveringPBI:
        def execute(self, model_id, dax):
            if "DISTINCT" in dax:  # the scope-discovery query
                return pd.DataFrame({"C_Dim_Geography[country]": ["AT"]}), None
            return (
                pd.DataFrame(
                    [
                        {
                            "C_Dim_Geography[country]": "AT",
                            "C_Dim_calendar[fiscper]": "2025001",
                            "sweetener_yield_bp": 1.0,
                            "pet_yield_bp": 1.0,
                        }
                    ]
                ),
                None,
            )

    tool = UCMVReconciliationTool()
    monkeypatch.setattr(tool, "_build_sql_executor", lambda *a, **k: _FakeSQL(ucmv_df))
    monkeypatch.setattr(tool, "_build_pbi_executor", lambda *a, **k: _DiscoveringPBI())

    data = json.loads(
        tool._run(mapping=MAPPING_YAML, warehouse_id="wh-1", reference_years=[2025])
    )
    view = data["views"]["cat.sch.fact_sc"]
    assert view["measures"]["sweetener_yield_bp"]["pct_aligned"] == 100.0


def test_multi_view_via_mappings_json(monkeypatch):
    import yaml

    mp = yaml.safe_load(MAPPING_YAML)
    mappings_json = json.dumps({"view_a": mp, "view_b": mp})

    ucmv_df = pd.DataFrame(
        [
            {
                "country": "AT",
                "period": "2025001",
                "sweetener_yield_bp": 1.0,
                "pet_yield_bp": 1.0,
            }
        ]
    )
    pbi_df = pd.DataFrame(
        [
            {
                "C_Dim_Geography[country]": "AT",
                "C_Dim_calendar[fiscper]": "2025001",
                "sweetener_yield_bp": 1.0,
                "pet_yield_bp": 1.0,
            }
        ]
    )

    tool = UCMVReconciliationTool()
    monkeypatch.setattr(tool, "_build_sql_executor", lambda *a, **k: _FakeSQL(ucmv_df))
    monkeypatch.setattr(tool, "_build_pbi_executor", lambda *a, **k: _FakePBI(pbi_df))

    data = json.loads(
        tool._run(
            mappings_json=mappings_json,
            warehouse_id="wh-1",
            reference_years=[2025],
            dimension_values=["AT"],
        )
    )
    assert set(data["views"]) == {"view_a", "view_b"}
    assert data["overall"]["views_scored"] == 2


def test_config_injected_auth_not_in_schema():
    """PBI credentials are constructor-injected, never LLM-fillable."""
    tool = UCMVReconciliationTool(pbi_access_token="secret", pbi_workspace_id="ws-x")
    props = tool.args_schema.model_json_schema().get("properties", {})
    assert "pbi_access_token" not in props
    assert "pbi_client_secret" not in props
    assert tool._default_config["pbi_access_token"] == "secret"


class _RoutingSQL:
    """UC executor that answers the scale query with counts and the reconciliation
    query with the frame."""

    def __init__(self, ucmv_df, scale_row):
        self._ucmv_df = ucmv_df
        self._scale_row = scale_row

    def execute(self, sql):
        if "COUNT_IF" in sql:
            return pd.DataFrame([self._scale_row]), None
        return self._ucmv_df.copy(), None


_UC_LEAK = 7654321.125
_PBI_LEAK = 0.31415926


def _leaky_frames():
    ucmv_df = pd.DataFrame(
        [
            {
                "country": "AT",
                "period": "2025001",
                "sweetener_yield_bp": _UC_LEAK,
                "pet_yield_bp": 1.0,
            },
            {
                "country": "AT",
                "period": "2025002",
                "sweetener_yield_bp": 0.5,
                "pet_yield_bp": 2.0,
            },
        ]
    )
    pbi_df = pd.DataFrame(
        [
            {
                "C_Dim_Geography[country]": "AT",
                "C_Dim_calendar[fiscper]": "2025001",
                "sweetener_yield_bp": _PBI_LEAK,
                "pet_yield_bp": 1.0,
            },
            {
                "C_Dim_Geography[country]": "AT",
                "C_Dim_calendar[fiscper]": "2025002",
                "sweetener_yield_bp": 0.5,
                "pet_yield_bp": 9.0,
            },
        ]
    )
    return ucmv_df, pbi_df


def test_statistics_only_output_contains_no_values(monkeypatch):
    ucmv_df, pbi_df = _leaky_frames()
    tool = UCMVReconciliationTool(statistics_only=True)
    monkeypatch.setattr(tool, "_build_sql_executor", lambda *a, **k: _FakeSQL(ucmv_df))
    monkeypatch.setattr(tool, "_build_pbi_executor", lambda *a, **k: _FakePBI(pbi_df))

    raw = tool._run(
        mapping=MAPPING_YAML,
        warehouse_id="wh-1",
        reference_years=[2025],
        dimension_values=["AT"],
    )

    assert "7654321.125" not in raw
    assert "0.31415926" not in raw
    assert "sample_mismatches" not in raw
    assert "max_abs_delta" not in raw
    view = json.loads(raw)["views"]["cat.sch.fact_sc"]
    assert view["statistics_only"] is True
    sweet = view["measures"]["sweetener_yield_bp"]
    assert sweet["missing_in_uc"] + sweet["extra_in_uc"] + sweet["comparable"] >= 1
    assert sweet["comparable_aligned"] <= sweet["comparable"]
    assert "classification" in sweet


def test_default_output_still_has_sample_values(monkeypatch):
    """The option is opt-in: without it the sample mismatches keep their values."""
    ucmv_df, pbi_df = _leaky_frames()
    tool = UCMVReconciliationTool()
    monkeypatch.setattr(tool, "_build_sql_executor", lambda *a, **k: _FakeSQL(ucmv_df))
    monkeypatch.setattr(tool, "_build_pbi_executor", lambda *a, **k: _FakePBI(pbi_df))

    raw = tool._run(
        mapping=MAPPING_YAML,
        warehouse_id="wh-1",
        reference_years=[2025],
        dimension_values=["AT"],
    )
    view = json.loads(raw)["views"]["cat.sch.fact_sc"]
    assert "sample_mismatches" in view["measures"]["sweetener_yield_bp"]
    assert "statistics_only" not in view


def test_scale_check_reports_verdicts_by_counts(monkeypatch):
    ucmv_df, pbi_df = _leaky_frames()
    # groups=2; sweetener: 2 non-null, 2 above -> 0-100; pet: 2 non-null, 0 above -> fraction
    tool = UCMVReconciliationTool(scale_check=True)
    monkeypatch.setattr(
        tool,
        "_build_sql_executor",
        lambda *a, **k: _RoutingSQL(ucmv_df, [2, 2, 2, 2, 0]),
    )
    monkeypatch.setattr(tool, "_build_pbi_executor", lambda *a, **k: _FakePBI(pbi_df))

    raw = tool._run(
        mapping=MAPPING_YAML,
        warehouse_id="wh-1",
        reference_years=[2025],
        dimension_values=["AT"],
    )
    scale = json.loads(raw)["views"]["cat.sch.fact_sc"]["scale_check"]
    assert scale["measures"]["sweetener_yield_bp"]["verdict"] == "0-100"
    assert scale["measures"]["pet_yield_bp"]["verdict"] == "fraction"
    # The scale section is counts only, even when value output is enabled.
    assert "7654321" not in json.dumps(scale)


# ── a view is still compared with a text/number key and with an erroring measure ──


def _two_period_frames(pbi_country):
    ucmv_df = pd.DataFrame(
        [
            {
                "country": 40,
                "period": period,
                "sweetener_yield_bp": 0.5,
                "pet_yield_bp": 2.0,
            }
            for period in ("2025001", "2025002")
        ]
    )
    pbi_rows = [
        {
            "C_Dim_Geography[country]": pbi_country,
            "C_Dim_calendar[fiscper]": period,
            "sweetener_yield_bp": 0.5,
            "pet_yield_bp": 2.0,
        }
        for period in ("2025001", "2025002")
    ]
    return ucmv_df, pbi_rows


def test_a_text_dimension_against_an_integer_one_is_compared_and_said_so(monkeypatch):
    """Was: "You are trying to merge on object and int64 columns", and no measure compared."""
    ucmv_df, pbi_rows = _two_period_frames("40")
    tool = UCMVReconciliationTool()
    monkeypatch.setattr(tool, "_build_sql_executor", lambda *a, **k: _FakeSQL(ucmv_df))
    monkeypatch.setattr(
        tool, "_build_pbi_executor", lambda *a, **k: _FakePBI(pd.DataFrame(pbi_rows))
    )
    data = json.loads(
        tool._run(
            mapping=MAPPING_YAML,
            warehouse_id="wh-1",
            reference_years=[2025],
            dimension_values=[40],
        )
    )
    view = data["views"]["cat.sch.fact_sc"]
    assert "error" not in view
    assert view["summary"]["measures_at_100"] == 2
    assert view["summary"]["cells_total"] == 4
    assert view["dimension_compared_as_text"].startswith(
        "dimension 'country' is number in the metric view and text in Power BI"
    )


def test_a_measure_that_errors_in_power_bi_is_named_and_the_other_is_compared(
    monkeypatch,
):
    """Was: "DAX query failed (direct measures)", and no measure of the view compared."""
    ucmv_df, pbi_rows = _two_period_frames(40)

    class _ErroringPBI:
        def execute(self, model_id, dax):
            if "PET_Yeild_BP" in dax:
                return pd.DataFrame(), "HTTP 400: Calculation error in measure PET"
            frame = pd.DataFrame(pbi_rows).drop(columns=["pet_yield_bp"])
            return frame, None

    tool = UCMVReconciliationTool()
    monkeypatch.setattr(tool, "_build_sql_executor", lambda *a, **k: _FakeSQL(ucmv_df))
    monkeypatch.setattr(tool, "_build_pbi_executor", lambda *a, **k: _ErroringPBI())
    data = json.loads(
        tool._run(
            mapping=MAPPING_YAML,
            warehouse_id="wh-1",
            reference_years=[2025],
            dimension_values=[40],
        )
    )
    view = data["views"]["cat.sch.fact_sc"]
    assert view["pbi_error_measures"] == {
        "pet_yield_bp": "HTTP 400: Calculation error in measure PET"
    }
    assert list(view["measures"]) == ["sweetener_yield_bp"]
    assert view["measures"]["sweetener_yield_bp"]["pct_aligned"] == 100.0
    assert view["summary"]["measures_pbi_error"] == 1
    assert data["overall"]["measures_pbi_error"] == 1
    assert "dimension_compared_as_text" not in view
