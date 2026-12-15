"""The deployer against what a SQL warehouse really answered (2026-12-07).

Every DESCRIBE document and error text here was captured from a real run; see
``_metric_view_live_describe``. Only the ``CREATE OR REPLACE`` is simulated: it stores
the YAML it was sent, where the warehouse would write it again in its own form.
"""

import json
import re
from unittest.mock import MagicMock, patch

import yaml

from src.services.tools.metric_view_deployer_tool import MetricViewDeployerTool
from src.services.tools.metric_view_deployer_utils.definition import (
    definition_differences,
    deployed_spec,
    parse_yaml_spec,
)
from src.services.tools.metric_view_utils.drift.external_change import (
    classify_external_change,
)

from ._metric_view_live_describe import (
    ALTERED_DOCUMENT,
    DEPLOYED_DOCUMENT,
    DUPLICATE_NAME_ERROR,
    MATERIALIZED_DOCUMENT,
    MISSING_VIEW_ERROR,
    UNRESOLVED_COLUMN_ERROR,
    YAML,
    describe_result,
    failed,
)
from .test_metric_view_deployer_modes import OK, FakeWarehouse

VIEW = "orders"
ADDED = ["order_month", "clerk"]


class Warehouse:
    """One view: DESCRIBE answers with a captured document (or the captured error of a
    missing view), a DDL either fails with ``ddl_error`` or replaces the definition."""

    def __init__(self, document: dict | None, ddl_error: str | None = None):
        self.document = document
        self.ddl_error = ddl_error

    def describe(self, sql: str) -> dict:
        if self.document is None:
            return failed(MISSING_VIEW_ERROR)
        return describe_result(self.document)

    def ddl(self, sql: str) -> dict:
        if self.ddl_error:
            return failed(self.ddl_error)
        text = re.search(r"\$\$\n(.*)\n\$\$", sql, re.DOTALL).group(1)
        spec = yaml.safe_load(text)
        columns = [{"name": d["name"]} for d in spec["dimensions"]]
        columns += [{"name": m["name"], "is_measure": True} for m in spec["measures"]]
        self.document = {**DEPLOYED_DOCUMENT, "view_text": text, "columns": columns}
        return OK

    def fake(self) -> FakeWarehouse:
        return FakeWarehouse(
            [
                ("CREATE OR REPLACE VIEW", self.ddl),
                ("DESCRIBE TABLE EXTENDED", self.describe),
            ]
        )

    @property
    def dimensions(self) -> list[str]:
        return [
            d["name"] for d in yaml.safe_load(self.document["view_text"])["dimensions"]
        ]


def _run(warehouse: FakeWarehouse, text: str = YAML, tool=None, **kwargs) -> dict:
    tool = tool or MetricViewDeployerTool()
    auth = MagicMock()
    auth.workspace_url = "https://test.azuredatabricks.net"
    auth.get_headers.return_value = {"Authorization": "Bearer t"}
    with (
        patch.object(tool, "_authenticate", return_value=auth),
        patch.object(tool, "_execute_sql_sync", side_effect=warehouse),
    ):
        return json.loads(
            tool._run(
                yaml_specs_json=json.dumps({VIEW: text}), warehouse_id="wh-1", **kwargs
            )
        )


def _verify(document: dict, text: str = YAML) -> dict:
    warehouse = Warehouse(document).fake()
    data = _run(warehouse, text, mode="verify")
    assert warehouse.statements("CREATE OR REPLACE VIEW") == []
    return data["results"][VIEW]


class TestTheWarehouseRewritesTheDefinition:
    def test_the_text_that_comes_back_is_not_the_text_that_was_sent(self):
        live = DEPLOYED_DOCUMENT["view_text"]
        assert live.startswith("version: 1.1\n")  # sent as version: '1.1'
        assert "# ───" in YAML and "#" not in live  # YAML comments are gone
        assert "comment: |-" in YAML
        assert 'comment: "Orders of the TPC-H sample' in live
        assert "\n\n  - name: order_priority" in live  # a blank line between items
        assert DEPLOYED_DOCUMENT["type"] == "METRIC_VIEW"

    def test_a_dimension_column_has_no_is_measure_key(self):
        by_name = {c["name"]: c for c in DEPLOYED_DOCUMENT["columns"]}
        assert "is_measure" not in by_name["order_status"]
        assert by_name["total_price"]["is_measure"] is True
        parsed = MetricViewDeployerTool._parse_describe_json_columns(
            describe_result(DEPLOYED_DOCUMENT)["data"]
        )
        assert parsed == (
            {"total_price", "order_count"},
            {"order_status", "order_priority", "order_year"},
        )

    def test_the_rewritten_definition_is_verified_against_the_yaml(self):
        result = _verify(DEPLOYED_DOCUMENT)
        assert result["status"] == "verified"
        assert result["differences"] == []


class TestVerifyOnRealDescribes:
    def test_an_alter_view_that_added_dimensions_is_external_additive_change(self):
        result = _verify(ALTERED_DOCUMENT)
        assert result["status"] == "external_additive_change"
        assert result["added_dimensions"] == ADDED
        assert result["differences"] == [
            "dimension order_month (only deployed)",
            "dimension clerk (only deployed)",
        ]

    def test_an_added_materialization_is_a_difference_and_not_additive(self):
        # Live, before the fix: reported as external_additive_change, and a redeploy
        # that kept the two dimensions dropped the materialization without a word.
        result = _verify(MATERIALIZED_DOCUMENT)
        assert result["status"] == "differs"
        assert "added_dimensions" not in result
        assert result["differences"] == [
            "dimension order_month (only deployed)",
            "dimension clerk (only deployed)",
            "materialization",
        ]

    def test_a_materialization_alone_is_no_longer_verified(self):
        spec = yaml.safe_load(MATERIALIZED_DOCUMENT["view_text"])
        ours = {**spec, "materialization": None}
        assert definition_differences(ours, spec) == ["materialization"]

    def test_the_schedule_comes_back_in_upper_case_and_still_matches(self):
        deployed = deployed_spec(MATERIALIZED_DOCUMENT["view_text"])
        assert deployed["materialization"]["schedule"] == "EVERY 6 HOURS"
        sent = """
materialization:
  schedule: every 6 hours
  mode: relaxed
  materialized_views:
    - name: baseline
      type: unaggregated
"""
        ours = parse_yaml_spec(YAML + sent)
        change = classify_external_change(ours, deployed)
        assert change.additive and change.added_dimensions == ADDED
        other = parse_yaml_spec(YAML + sent.replace("6 hours", "12 hours"))
        assert "materialization" in definition_differences(other, deployed)

    def test_a_missing_view_is_missing(self):
        data = _run(Warehouse(None).fake(), mode="verify")
        assert data["results"][VIEW]["status"] == "missing"


class TestParameters:
    # view_text of a view created with ``default: "'F'"``, as the warehouse returned it.
    LIVE = """version: 1.1

source: samples.tpch.orders

parameters:
  - name: p_status
    data_type: string
    default: '''F'''

dimensions:
  - name: order_status
    expr: source.o_orderstatus

measures:
  - name: status_count
    expr: COUNT(1) FILTER (WHERE source.o_orderstatus = p_status)"""
    SENT = LIVE.replace("'''F'''", "\"'F'\"").replace("1.1", "'1.1'")

    def test_the_block_kasal_writes_comes_back_equal(self):
        assert self.SENT != self.LIVE
        assert (
            definition_differences(parse_yaml_spec(self.SENT), deployed_spec(self.LIVE))
            == []
        )

    def test_a_parameter_only_the_deployed_view_has_is_a_difference(self):
        ours = parse_yaml_spec(self.SENT)
        del ours["parameters"]
        assert definition_differences(ours, deployed_spec(self.LIVE)) == ["parameters"]

    def test_a_changed_default_is_a_difference(self):
        ours = parse_yaml_spec(self.SENT.replace("'F'", "'O'"))
        assert definition_differences(ours, deployed_spec(self.LIVE)) == ["parameters"]


class TestRedeployOnRealDescribes:
    def test_a_first_deploy_reads_the_not_found_error_as_nothing_to_keep(self):
        warehouse = Warehouse(None)
        entry = _run(warehouse.fake())["deployment_results"][VIEW]
        assert entry["status"] == "deployed"
        assert "external_dimensions" not in entry
        assert warehouse.document["view_text"] == YAML.strip()

    def test_keep_carries_the_added_dimensions_over_as_the_view_defines_them(self):
        warehouse = Warehouse(ALTERED_DOCUMENT)
        fake = warehouse.fake()
        entry = _run(fake)["deployment_results"][VIEW]
        assert entry["status"] == "deployed"
        assert entry["external_dimensions"] == {
            "policy": "keep",
            "dimensions": ADDED,
            "provenance": "external_additive_change",
            "action": "kept",
            "kept": ADDED,
        }
        sent = warehouse.document["view_text"]
        added = [d for d in yaml.safe_load(sent)["dimensions"] if d["name"] in ADDED]
        assert added == [
            {
                "name": "order_month",
                "expr": "MONTH(source.o_orderdate)",
                "comment": "Month of the order: 1-12",
            },
            {"name": "clerk", "expr": "source.o_clerk", "display_name": "Clerk"},
        ]
        # Every line of Kasal's YAML is still there, in order.
        kept_lines = iter(sent.split("\n"))
        assert all(line in kept_lines for line in YAML.strip().split("\n"))
        assert entry["schema_check"]["definition"]["verified"] is True
        # One DESCRIBE before the statement, one after it.
        assert len(fake.statements("DESCRIBE TABLE EXTENDED")) == 2

    def test_overwrite_names_what_it_removed(self):
        warehouse = Warehouse(ALTERED_DOCUMENT)
        tool = MetricViewDeployerTool(external_dimensions="overwrite")
        entry = _run(warehouse.fake(), tool=tool)["deployment_results"][VIEW]
        assert entry["external_dimensions"]["action"] == "overwritten"
        assert "order_month, clerk" in entry["message"]
        assert warehouse.dimensions == ["order_status", "order_priority", "order_year"]

    def test_ask_sends_no_statement_that_changes_the_view(self):
        warehouse = Warehouse(ALTERED_DOCUMENT)
        fake = warehouse.fake()
        tool = MetricViewDeployerTool(external_dimensions="ask")
        data = _run(fake, tool=tool)
        assert data["deployment_results"][VIEW]["status"] == "needs_decision"
        assert data["decisions_needed"][0]["dimensions"] == ADDED
        assert warehouse.document is ALTERED_DOCUMENT
        assert [c.split()[0] for c in fake.calls] == ["CREATE", "DESCRIBE"]
        assert "CREATE SCHEMA IF NOT EXISTS" in fake.calls[0]

    def test_a_materialization_makes_the_provenance_unproven(self):
        warehouse = Warehouse(MATERIALIZED_DOCUMENT)
        entry = _run(warehouse.fake())["deployment_results"][VIEW]
        assert entry["external_dimensions"]["provenance"] == "unproven"
        assert entry["external_dimensions"]["kept"] == ADDED

    def test_a_name_in_another_case_is_a_collision_and_the_yaml_wins(self):
        # The warehouse refuses two names that differ only in case
        # (DUPLICATE_NAME_ERROR), so the deployed dimension cannot be kept beside it.
        assert "Duplicate names" in DUPLICATE_NAME_ERROR
        text = YAML.replace(
            "\n# ─── Measures",
            "  - name: Clerk\n    expr: UPPER(source.o_clerk)\n\n# ─── Measures",
        )
        warehouse = Warehouse(ALTERED_DOCUMENT)
        entry = _run(warehouse.fake(), text)["deployment_results"][VIEW]
        report = entry["external_dimensions"]
        assert report["collisions"] == ["clerk"]
        assert report["kept"] == ["order_month"]
        assert report["provenance"] == "unproven"
        assert "clerk" in entry["message"]
        assert warehouse.dimensions == [
            "order_status",
            "order_priority",
            "order_year",
            "Clerk",
            "order_month",
        ]

    def test_a_kept_dimension_that_fails_the_statement_leaves_the_view(self):
        warehouse = Warehouse(ALTERED_DOCUMENT, ddl_error=UNRESOLVED_COLUMN_ERROR)
        entry = _run(warehouse.fake())["deployment_results"][VIEW]
        assert entry["status"] == "error"
        assert entry["message"].startswith("[UNRESOLVED_COLUMN.WITH_SUGGESTION]")
        assert "`source`.`o_clerk`" in entry["message"]
        # The statement failed: the message must not say anything was deployed.
        assert "was deployed" not in entry["message"]
        assert "the view is as it was" in entry["message"]
        assert "(order_month, clerk)" in entry["message"]
        assert "'overwrite'" in entry["message"]
        assert warehouse.document is ALTERED_DOCUMENT
