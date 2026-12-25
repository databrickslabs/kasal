"""A dimension read from a sheet is not joined, also under a qualified name; the run's files
carry the definitions the reconciliation loop healed and deployed.

Made-up model: a fact ``Fact_Sales`` and a dimension ``Dim_Region`` whose Power Query reads
``Excel.Workbook(...){[Item="Sheet1"]}``. In read mode the join source came out as
``<target>.Sheet1``, which the bare-name guard let through; the deploy then failed on it.
"""

import json
from unittest.mock import AsyncMock, patch

import pytest
import yaml

from src.services.tools.metric_view_utils.mquery_parser import MQueryParser
from src.services.tools.metric_view_utils.pipeline import MetricViewPipeline
from src.services.tools.metric_view_utils.unresolvable_joins import (
    file_sourced_tables,
    unresolvable_reason,
)
from src.services.tools.uc_metric_view_generator_utils import reconciliation_gate
from tests.unit.services.tools.metric_view_utils.test_join_source_resolution import (
    CAT,
    COMPANY,
    FACT,
    MEASURES,
    REGION,
    SCH,
    _jk,
)

SHEET_M = REGION["mquery"]
COMMENTED_M = (
    'let\n  // Source = Excel.Workbook(File.Contents("x.xlsx"))\n'
    '  Source = Databricks.Catalogs("example.com", "/sql/1.0/warehouses/x"),\n'
    '  t = Source{[Name="main"]}[Data]\nin t'
)


def _pipeline(source_table, **config):
    pipeline = MetricViewPipeline(
        mapping=[dict(m) for m in MEASURES],
        mquery_tables=MQueryParser().parse_json([FACT, COMPANY, REGION]),
        config={
            "join_key_map": _jk(Dim_Region={"source_table": source_table}),
            "table_mquery_expressions": {"Dim_Region": SHEET_M},
            **config,
        },
    )
    pipeline.run()
    return pipeline


def _joins(pipeline):
    doc = yaml.safe_load(pipeline.emit_all_yaml(catalog=CAT, schema=SCH)["Fact_Sales"])
    return {j["name"]: j["source"] for j in doc.get("joins", [])}


class TestTheGuard:
    def test_the_sheet_table_is_known_from_its_m(self):
        found = file_sourced_tables({"Dim_Region": SHEET_M, "Other": COMMENTED_M})
        assert found == {"dim_region": "Excel.Workbook"}

    def test_a_qualified_name_of_a_sheet_table_has_no_uc_source(self):
        reason = unresolvable_reason(
            "tgt.ucmv.Sheet1",
            namespace="tgt.ucmv",
            placeholders={},
            file_kind="Excel.Workbook",
        )
        assert "no Unity Catalog source" in reason and "Excel.Workbook" in reason

    def test_a_view_or_known_table_still_keeps_it(self):
        for kw in (
            {"views": ["tgt.ucmv.Sheet1"]},
            {"known_tables": ["tgt.ucmv.sheet1"]},
        ):
            assert (
                unresolvable_reason(
                    "tgt.ucmv.Sheet1",
                    namespace="tgt.ucmv",
                    placeholders={},
                    file_kind="Excel.Workbook",
                    **kw,
                )
                == ""
            )

    def test_without_the_m_a_qualified_name_is_kept_as_before(self):
        assert (
            unresolvable_reason(
                "tgt.ucmv.Sheet1", namespace="tgt.ucmv", placeholders={}
            )
            == ""
        )


class TestInThePipeline:
    @pytest.mark.parametrize(
        "config",
        [
            {"read_from_source_layer": True, "source_layer_materialized": False},
            {"read_from_source_layer": True},
            {},
        ],
    )
    def test_the_qualified_sheet_join_is_not_emitted(self, config):
        pipeline = _pipeline("tgt.ucmv.Sheet1", **config)
        joins = _joins(pipeline)
        assert "dim_region" not in joins and "dim_company" in joins
        gaps = pipeline.get_results()["limitations"]["dropped_dimension_joins"]
        [gap] = [g for g in gaps if g["dimension"] == "Dim_Region"]
        assert "Excel.Workbook" in gap["reason"]
        assert gap["measures"] == ["Amount North"]

    def test_a_loaded_sheet_listed_in_known_tables_is_joined(self):
        pipeline = _pipeline("tgt.ucmv.Sheet1", known_tables=["tgt.ucmv.Sheet1"])
        assert _joins(pipeline)["dim_region"] == "tgt.ucmv.Sheet1"


# ── the loop's healed definitions are stored as the run's newest ──


class _Tool:
    def __init__(self):
        self._save_dax_to_conversion_history = AsyncMock()


def test_the_loop_stores_its_final_definitions():
    tool = _Tool()
    loop_out = {
        "stop_reason": "max_cycles",
        "cycles": [{}],
        "yaml": {"ucm_fact_sales": "version: 1.1\n# healed\n"},
        "sql": {"ucm_fact_sales": "-- reference"},
        "pbi_ucmv_mapping": {"ucm_fact_sales": "measures: []\n"},
    }
    settings = {"catalog": "tgt", "schema_name": "ucmv", "dataset_id": "ds"}
    reconciliation_gate.store_final_definitions(tool, loop_out, settings.get)
    kwargs = vars(tool._save_dax_to_conversion_history.await_args.args[0])
    assert kwargs["yaml_output"] == {"ucm_fact_sales": "version: 1.1\n# healed\n"}
    assert kwargs["pbi_ucmv_mapping"] == {"ucm_fact_sales": "measures: []\n"}
    assert kwargs["catalog"] == "tgt" and kwargs["schema"] == "ucmv"


def test_storing_nothing_or_failing_is_quiet():
    tool = _Tool()
    reconciliation_gate.store_final_definitions(tool, {"yaml": {}}, {}.get)
    tool._save_dax_to_conversion_history.assert_not_called()
    tool._save_dax_to_conversion_history = AsyncMock(side_effect=RuntimeError("db"))
    reconciliation_gate.store_final_definitions(tool, {"yaml": {"v": "x"}}, {}.get)


def test_the_gate_stores_what_the_loop_returns():
    tool = _Tool()
    loop_out = {"stop_reason": "target_reached", "cycles": [], "yaml": {"v": "healed"}}
    with (
        patch(
            "src.services.tools.ucmv_iterative_recon.run_from_generator",
            return_value=loop_out,
        ),
        patch(
            "src.services.tools.metric_view_utils.reconciliation_prereqs."
            "missing_reconciliation_inputs",
            return_value=[],
        ),
    ):
        report, skipped = reconciliation_gate.run_reconciliation_gate(
            tool, {"enable_reconciliation": True}, {"enable_reconciliation": True}.get
        )
    assert skipped is None and json.loads(report)["yaml"] == {"v": "healed"}
    stored = vars(tool._save_dax_to_conversion_history.await_args.args[0])
    assert stored["yaml_output"] == {"v": "healed"}
