"""A pipeline config reused for another target: its names follow the run, or the run says why not.

The defect: a config generated for ``cat.sch_a`` names a dimension join source
``cat.sch_a.dim_region`` (the placeholder the source layer binds to the dimension's view in the
same schema). Generating into ``cat.sch_b`` from it left the join on the old schema, and deploy
healing dropped it without a word. Made-up names throughout.
"""

from __future__ import annotations

import json
from unittest.mock import AsyncMock, patch

import yaml

from src.services.tools.metric_view_utils.config_target import (
    TARGET_KEY,
    retarget,
    stamp,
    unmarked_mismatch,
)
from src.services.tools.uc_metric_view_generator_tool import UCMetricViewGeneratorTool


def _config(schema: str, marked: bool) -> dict:
    config = {
        "read_from_source_layer": True,
        "join_key_map": {
            "Dim_Region": {
                "alias": "dim_region",
                "join_key": "region_id",
                "dim_columns": ["region_name"],
            }
        },
        "enrichment_joins": {
            "Fact_Sales": [
                {
                    "name": "geo",
                    "source": f"cat.{schema}.dim_region",
                    "join_on": "source.region_id = geo.region_id",
                    "dim_columns": ["region_name"],
                }
            ]
        },
        "known_tables": [f"cat.{schema}.loaded_by_hand"],
    }
    return stamp(config, "cat", schema) if marked else config


def test_stamp_records_the_target():
    assert _config("sch_a", True)[TARGET_KEY] == {"catalog": "cat", "schema": "sch_a"}


def test_names_under_the_configs_target_move_to_the_runs():
    config = _config("sch_a", True)
    config["mapping_only_tables"] = {"Map": {"source": "`cat`.`sch_a`.`src_map`"}}
    config["note"] = "SELECT * FROM cat.sch_a.x JOIN other.sch_a.y JOIN cat.sch_ab.z"
    report = retarget(config, "cat", "sch_b")
    assert report == {"from": "cat.sch_a", "to": "cat.sch_b", "names_rewritten": 3}
    assert (
        config["enrichment_joins"]["Fact_Sales"][0]["source"] == "cat.sch_b.dim_region"
    )
    assert config["mapping_only_tables"]["Map"]["source"] == "cat.sch_b.`src_map`"
    # Another catalog, or a schema that only starts the same, is not the config's target.
    assert (
        config["note"]
        == "SELECT * FROM cat.sch_b.x JOIN other.sch_a.y JOIN cat.sch_ab.z"
    )
    # A table a person loaded stays where they put it; the record follows the run.
    assert config["known_tables"] == ["cat.sch_a.loaded_by_hand"]
    assert config[TARGET_KEY] == {"catalog": "cat", "schema": "sch_b"}


def test_the_same_target_or_no_record_changes_nothing():
    same = _config("sch_b", True)
    assert retarget(same, "CAT", "SCH_B") is None
    unmarked = _config("sch_a", False)
    assert retarget(unmarked, "cat", "sch_b") is None
    assert (
        unmarked["enrichment_joins"]["Fact_Sales"][0]["source"]
        == "cat.sch_a.dim_region"
    )


def test_an_unmarked_config_is_named_only_when_a_view_still_joins_the_other_target():
    config = _config("sch_a", False)
    stale = {"Fact_Sales": "joins:\n  - name: geo\n    source: cat.sch_a.dim_region\n"}
    bound = {
        "Fact_Sales": "joins:\n  - name: geo\n    source: cat.sch_b.src_dim_region\n"
    }
    warning = unmarked_mismatch(config, "cat", "sch_b", stale)
    assert "cat.sch_a" in warning and "cat.sch_b" in warning
    assert "Fact_Sales.geo (cat.sch_a.dim_region)" in warning
    assert unmarked_mismatch(config, "cat", "sch_b", bound) == ""
    assert unmarked_mismatch(config, "cat", "sch_a", stale) == ""
    assert unmarked_mismatch(_config("sch_a", True), "cat", "sch_b", stale) == ""


MEASURES = [
    {
        "measure_name": "Sales",
        "original_name": "Sales",
        "dax_expression": "SUM(Fact_Sales[amount])",
        "proposed_allocation": "Fact_Sales",
    }
]
MQUERY = [
    {
        "table_name": "Fact_Sales",
        "validation_passed": "Yes",
        "transpiled_sql": (
            "SELECT region_id, SUM(amount) AS amount FROM cat.raw.sales GROUP BY region_id"
        ),
    },
    {
        "table_name": "Dim_Region",
        "validation_passed": "Yes",
        "transpiled_sql": "SELECT region_id, region_name FROM cat.raw.region",
    },
]
RELATIONSHIPS = [
    {
        "from_table": "Fact_Sales",
        "from_column": "region_id",
        "to_table": "Dim_Region",
        "to_column": "region_id",
        "from_cardinality": "Many",
        "to_cardinality": "One",
        "is_active": True,
    }
]


def _generate(config: dict) -> dict:
    with patch.object(
        UCMetricViewGeneratorTool, "_save_dax_to_conversion_history", AsyncMock()
    ):
        raw = UCMetricViewGeneratorTool()._run(
            measures_json=json.dumps(MEASURES),
            mquery_json=json.dumps(MQUERY),
            relationships_json=json.dumps(RELATIONSHIPS),
            config_json=json.dumps(config),
            catalog="cat",
            schema_name="sch_b",
            use_llm_fallback=False,
        )
    return json.loads(raw)


def _joins(answer: dict) -> dict[str, str]:
    view = yaml.safe_load(answer["yaml"]["Fact_Sales"])
    return {j["name"]: j["source"] for j in view.get("joins", [])}


def test_a_config_for_another_schema_binds_its_joins_to_this_runs_views():
    answer = _generate(_config("sch_a", True))
    assert _joins(answer)["geo"] == "cat.sch_b.src_dim_region"
    assert answer["limitations"]["config_target"]["from"] == "cat.sch_a"
    assert not answer.get("warnings")


def test_an_unmarked_config_for_another_schema_is_named_in_the_warnings():
    answer = _generate(_config("sch_a", False))
    assert _joins(answer)["geo"] == "cat.sch_a.dim_region"
    assert any("cat.sch_a" in w and "config_target" in w for w in answer["warnings"])
