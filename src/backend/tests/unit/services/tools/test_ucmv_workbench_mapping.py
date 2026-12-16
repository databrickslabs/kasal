"""The workbench finds the generator's mapping and completes its draft before comparing.

Live: ``yaml`` is keyed by table (``FT_QSE``) and ``pbi_ucmv_mapping`` by view name
(``mv_qse``), so the workbench found no mapping; ``set_measure`` then built one without a
``time_dimension`` and the reconciliation failed with a bare ``KeyError: 'time_dimension'``.
"""

import pytest
import yaml

from src.services.tools.metric_view_utils.reconciliation.mapping import (
    load_mapping_dict,
)
from src.services.tools.ucmv_workbench_utils import edits
from src.services.tools.ucmv_workbench_utils.state import Workbench

VIEW_YAML = """version: '1.1'
source: cat.sch.src_fact_sales
dimensions:
  - name: fiscper
    expr: source.fiscper
  - name: region
    expr: source.region
measures:
  - name: revenue
    expr: SUM(source.amount)
"""

DRAFT = """# mv_sales.mapping_candidates.yml — DRAFT
binding:
  ucmv: mv_sales
  pbi_fact_table: TODO
  default_dimension: TODO
measures:
  - ucmv_measure: revenue
    pbi_kind: direct
    pbi_measure: revenue
"""


def _output(view_yaml=VIEW_YAML):
    return {
        "yaml": {"Fact_Sales": view_yaml},
        "pbi_ucmv_mapping": {"mv_sales": DRAFT},
        "specs_summary": {"Fact_Sales": {"view_name": "mv_sales"}},
        "resolved_measures_by_table": {
            "Fact_Sales": [
                {
                    "measure_name": "revenue",
                    "original_name": "Revenue",
                    "sql_expr": "SUM(source.amount)",
                    "dax_expression": "SUM(Sales[Amount])",
                    "source": "llm",
                }
            ]
        },
    }


def test_the_mapping_is_found_under_the_view_name_the_generator_keys_it_by():
    bench = Workbench.from_generator_output(_output())
    assert bench.view("Fact_Sales").mapping["binding"]["ucmv"] == "mv_sales"


def test_a_draft_is_completed_with_a_time_dimension_and_keeps_the_edit():
    bench = Workbench.from_generator_output(_output())
    bench.set_measure("Fact_Sales", "revenue_x2", "SUM(source.amount) * 2", "Rev x2")

    mapping = bench.reconciliation_mapping(
        "Fact_Sales", "sandbox.work.fact_sales", {"dataset_id": "d"}
    )

    assert mapping["time_dimension"]["ucmv"]["name"] == "fiscper"
    assert mapping["binding"]["ucmv_table"] == "sandbox.work.fact_sales"
    assert mapping["binding"]["pbi_fact_table"] == "Fact_Sales"
    by_name = {m["ucmv_measure"]: m for m in mapping["measures"]}
    assert by_name["revenue"]["pbi_measure"] == "Revenue"  # not the draft's snake name
    assert by_name["revenue_x2"]["pbi_measure"] == "Rev x2"
    load_mapping_dict(mapping)  # the comparison can read it


def test_a_draft_without_a_period_is_a_clear_error_not_a_key_error():
    no_period = VIEW_YAML.replace("fiscper", "posting_week")
    bench = Workbench.from_generator_output(_output(no_period))

    with pytest.raises(edits.EditError, match="no time_dimension"):
        bench.reconciliation_mapping("Fact_Sales", "sandbox.work.fact_sales", {})


def test_check_reads_the_deployers_results_and_names_the_failing_measures():
    """Live: ``check`` returned ``"results": null`` — the deployer's check mode
    answers under ``results``, and the workbench read other keys."""
    import json
    from unittest.mock import patch

    from src.services.tools.ucmv_workbench_tool import UCMVWorkbenchTool

    answer = {
        "mode": "check",
        "summary": {"total": 1, "failing": 1, "measures_failing": 1},
        "results": {
            "Fact_Sales": {
                "status": "failing",
                "measures": 3,
                "failing": 1,
                "per_measure": {
                    "revenue": {"status": "ok"},
                    "broken": {"status": "fail", "error": "UNRESOLVED_COLUMN fltp"},
                    "heavy": {"status": "slow", "seconds": 41.0},
                },
            }
        },
    }
    tool = UCMVWorkbenchTool(
        ucmv_output=json.dumps(_output()), catalog="sandbox", schema_name="work"
    )
    with patch(
        "src.services.tools.metric_view_deployer_tool.MetricViewDeployerTool._run",
        lambda self, **kwargs: json.dumps(answer),
    ):
        out = json.loads(tool._run(action="check", view="Fact_Sales"))

    assert out["status"] == "failing"
    assert out["failing_measures"] == {"broken": "UNRESOLVED_COLUMN fltp"}
    assert out["slow_measures"] == ["heavy"]
    assert out["results"]["per_measure"]["revenue"] == {"status": "ok"}


def test_a_mapping_without_a_time_dimension_is_refused_by_name():
    with pytest.raises(ValueError, match="no time_dimension"):
        load_mapping_dict(yaml.safe_load(DRAFT))
