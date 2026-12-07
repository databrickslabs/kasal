"""MetricViewDeployerTool and the dimensions somebody else added to a deployed view:
``verify`` reports them as their own class, a redeploy keeps, overwrites or asks, and a
dry run sends nothing whatever the setting. Every statement goes through a fake warehouse.
"""

import json
import re
from unittest.mock import MagicMock, patch

import pytest
import yaml

from src.services.tools.metric_view_deployer_tool import MetricViewDeployerTool

from .test_metric_view_deployer_modes import OK, YAML, FakeWarehouse, _describe, _run

ADDED = """  - name: customer_segment
    expr: segment
  - name: fiscal_year
    expr: YEAR(order_date)
"""
ADDED_NAMES = ["customer_segment", "fiscal_year"]
LIVE = YAML.replace("measures:", ADDED + "measures:")
POLICIES = ("keep", "overwrite", "ask")


class LiveView:
    """A deployed view: DESCRIBE returns its text, a successful DDL replaces it."""

    def __init__(self, text: str | None, ddl_ok: bool = True):
        self.text = text
        self.ddl_ok = ddl_ok

    def describe(self, sql: str) -> dict:
        if self.text is None:
            return {"success": False, "error": "TABLE_OR_VIEW_NOT_FOUND"}
        spec = yaml.safe_load(self.text)
        return _describe(
            "pre\n" + self.text,
            measures=[m["name"] for m in spec["measures"]],
            dims=[d["name"] for d in spec.get("dimensions", [])],
        )

    def ddl(self, sql: str) -> dict:
        if not self.ddl_ok:
            return {"success": False, "error": "UNRESOLVED_COLUMN segment"}
        self.text = re.search(r"\$\$\n(.*)\n\$\$", sql, re.DOTALL).group(1) + "\n"
        return OK

    def warehouse(self) -> FakeWarehouse:
        return FakeWarehouse(
            [
                ("CREATE OR REPLACE VIEW", self.ddl),
                ("DESCRIBE TABLE EXTENDED", self.describe),
            ]
        )


def _deploy_yaml(text: str, warehouse: FakeWarehouse) -> dict:
    """A deploy of ``text`` instead of the shared YAML (``_run`` always passes that one)."""
    tool = MetricViewDeployerTool()
    auth = MagicMock()
    auth.workspace_url = "https://test.azuredatabricks.net"
    auth.get_headers.return_value = {"Authorization": "Bearer t"}
    with (
        patch.object(tool, "_authenticate", return_value=auth),
        patch.object(tool, "_execute_sql_sync", side_effect=warehouse),
    ):
        return json.loads(
            tool._run(
                yaml_specs_json=json.dumps({"fact_sales": text}), warehouse_id="wh-1"
            )
        )


def _dimensions(text: str) -> list[str]:
    return [d["name"] for d in yaml.safe_load(text)["dimensions"]]


def _verify(live_text: str) -> dict:
    warehouse = FakeWarehouse(
        [("DESCRIBE TABLE EXTENDED", _describe("pre\n" + live_text))]
    )
    data = _run(MetricViewDeployerTool(), warehouse, mode="verify")
    assert warehouse.statements("CREATE OR REPLACE VIEW") == []
    return data


class TestVerifyClassifiesTheDifference:
    def test_added_dimensions_only_is_external_additive_change(self):
        data = _verify(LIVE)
        result = data["results"]["fact_sales"]
        assert result["status"] == "external_additive_change"
        assert result["added_dimensions"] == ADDED_NAMES
        assert result["verified"] is False
        assert result["differences"] == [
            "dimension customer_segment (only deployed)",
            "dimension fiscal_year (only deployed)",
        ]
        assert data["summary"]["external_additive_change"] == 1
        assert data["summary"]["differs"] == 0

    def test_added_dimension_plus_a_measure_change_stays_differs(self):
        data = _verify(LIVE.replace("COUNT(1)", "COUNT(DISTINCT id)"))
        result = data["results"]["fact_sales"]
        assert result["status"] == "differs"
        assert "added_dimensions" not in result
        assert "measure order_count (expr)" in result["differences"]
        assert data["summary"] | {"differs": 1, "external_additive_change": 0} == (
            data["summary"]
        )

    def test_a_removed_dimension_stays_differs(self):
        live = YAML.replace("  - name: region\n    expr: region\n", ADDED)
        result = _verify(live)["results"]["fact_sales"]
        assert result["status"] == "differs"
        assert "dimension region (missing)" in result["differences"]

    def test_a_dimension_whose_expression_changed_stays_differs(self):
        live = LIVE.replace("    expr: region\n", "    expr: UPPER(region)\n")
        result = _verify(live)["results"]["fact_sales"]
        assert result["status"] == "differs"
        assert "dimension region (expr)" in result["differences"]

    def test_an_identical_view_is_still_verified(self):
        assert _verify(YAML)["results"]["fact_sales"]["status"] == "verified"


class TestRedeployKeeps:
    def test_keep_is_the_default_and_merges_the_added_dimensions(self):
        live = LiveView(LIVE)
        warehouse = live.warehouse()
        data = _run(MetricViewDeployerTool(), warehouse)
        entry = data["deployment_results"]["fact_sales"]
        assert entry["status"] == "deployed"
        assert entry["external_dimensions"] == {
            "policy": "keep",
            "dimensions": ADDED_NAMES,
            "provenance": "external_additive_change",
            "action": "kept",
            "kept": ADDED_NAMES,
        }
        assert _dimensions(live.text) == ["region", *ADDED_NAMES]
        assert yaml.safe_load(live.text)["measures"] == yaml.safe_load(YAML)["measures"]
        # The post-deploy check compares the live view with what was deployed.
        assert entry["schema_check"]["definition"]["verified"] is True
        assert "message" not in entry
        # The live definition is read before the DDL replaces it.
        first_ddl = warehouse.calls.index(warehouse.statements("CREATE OR REPLACE")[0])
        assert "DESCRIBE TABLE EXTENDED" in " ".join(warehouse.calls[:first_ddl])
        # The YAML handed to the next step is Kasal's own.
        assert data["yaml"]["fact_sales"] == YAML

    def test_configured_keep_does_the_same(self):
        live = LiveView(LIVE)
        _run(MetricViewDeployerTool(external_dimensions="keep"), live.warehouse())
        assert _dimensions(live.text) == ["region", *ADDED_NAMES]

    def test_a_changed_yaml_keeps_them_and_says_the_provenance_is_unproven(self):
        live = LiveView(LIVE.replace("SUM(amount)", "SUM(legacy_amount)"))
        data = _run(MetricViewDeployerTool(), live.warehouse())
        entry = data["deployment_results"]["fact_sales"]
        assert entry["external_dimensions"]["action"] == "kept"
        assert entry["external_dimensions"]["provenance"] == "unproven"
        deployed = yaml.safe_load(live.text)
        assert deployed["measures"][0]["expr"] == "SUM(amount)"
        assert _dimensions(live.text) == ["region", *ADDED_NAMES]

    def test_a_first_deploy_has_nothing_to_keep(self):
        live = LiveView(None)
        data = _run(MetricViewDeployerTool(), live.warehouse())
        entry = data["deployment_results"]["fact_sales"]
        assert entry["status"] == "deployed"
        assert "external_dimensions" not in entry
        assert live.text == YAML

    def test_a_view_without_extra_dimensions_deploys_the_yaml_unchanged(self):
        live = LiveView(YAML.replace("SUM(amount)", "SUM(legacy_amount)"))
        data = _run(MetricViewDeployerTool(), live.warehouse())
        assert "external_dimensions" not in data["deployment_results"]["fact_sales"]
        assert live.text == YAML

    def test_an_added_name_the_yaml_uses_in_another_case_is_not_kept(self):
        live = LiveView(LIVE)
        yaml_with_own = YAML.replace(
            "measures:", "  - name: Fiscal_Year\n    expr: fy\nmeasures:"
        )
        warehouse = live.warehouse()
        data = _deploy_yaml(yaml_with_own, warehouse)
        entry = data["deployment_results"]["fact_sales"]
        report = entry["external_dimensions"]
        assert report["collisions"] == ["fiscal_year"]
        assert report["kept"] == ["customer_segment"]
        assert _dimensions(live.text) == ["region", "Fiscal_Year", "customer_segment"]
        assert "fiscal_year" in entry["message"]

    def test_an_added_name_the_yaml_now_defines_is_deployed_as_the_yaml_has_it(self):
        live = LiveView(LIVE)
        yaml_with_own = YAML.replace(
            "measures:", "  - name: fiscal_year\n    expr: fy\nmeasures:"
        )
        data = _deploy_yaml(yaml_with_own, live.warehouse())
        report = data["deployment_results"]["fact_sales"]["external_dimensions"]
        assert report["dimensions"] == ["customer_segment"]
        assert report["kept"] == ["customer_segment"]
        deployed = {
            d["name"]: d["expr"] for d in yaml.safe_load(live.text)["dimensions"]
        }
        assert deployed == {
            "region": "region",
            "fiscal_year": "fy",
            "customer_segment": "segment",
        }

    def test_a_failed_ddl_leaves_the_view_and_names_the_kept_dimensions(self):
        live = LiveView(LIVE, ddl_ok=False)
        data = _run(MetricViewDeployerTool(), live.warehouse())
        entry = data["deployment_results"]["fact_sales"]
        assert entry["status"] == "error"
        assert "UNRESOLVED_COLUMN" in entry["message"]
        assert "customer_segment, fiscal_year" in entry["message"]
        assert "overwrite" in entry["message"]
        assert live.text == LIVE

    def test_a_kept_dimension_with_dangerous_sql_blocks_the_redeploy(self):
        live = LiveView(LIVE.replace("YEAR(order_date)", "$$ DROP TABLE t"))
        warehouse = live.warehouse()
        data = _run(MetricViewDeployerTool(), warehouse)
        entry = data["deployment_results"]["fact_sales"]
        assert entry["status"] == "error"
        assert "View left as is" in entry["message"]
        assert warehouse.statements("CREATE OR REPLACE VIEW") == []

    def test_an_unreadable_live_definition_is_said_and_does_not_stop_the_deploy(self):
        state = {"ddl": False}

        def describe(sql):
            if not state["ddl"]:
                return {"success": False, "error": "PERMISSION_DENIED"}
            return _describe("pre\n" + YAML)

        def ddl(sql):
            state["ddl"] = True
            return OK

        warehouse = FakeWarehouse(
            [("CREATE OR REPLACE VIEW", ddl), ("DESCRIBE TABLE EXTENDED", describe)]
        )
        data = _run(MetricViewDeployerTool(), warehouse)
        entry = data["deployment_results"]["fact_sales"]
        assert entry["status"] == "deployed"
        assert entry["external_dimensions"]["checked"] is False


class TestRedeployOverwrites:
    def test_overwrite_deploys_the_yaml_and_names_what_it_removed(self):
        live = LiveView(LIVE)
        tool = MetricViewDeployerTool(external_dimensions="overwrite")
        data = _run(tool, live.warehouse())
        entry = data["deployment_results"]["fact_sales"]
        assert entry["status"] == "deployed"
        assert entry["external_dimensions"]["action"] == "overwritten"
        assert entry["external_dimensions"]["dimensions"] == ADDED_NAMES
        assert "customer_segment, fiscal_year" in entry["message"]
        assert live.text == YAML


class TestRedeployAsks:
    def test_ask_leaves_the_view_and_returns_a_decision_to_make(self):
        live = LiveView(LIVE)
        warehouse = live.warehouse()
        data = _run(MetricViewDeployerTool(external_dimensions="ask"), warehouse)
        entry = data["deployment_results"]["fact_sales"]
        assert entry["status"] == "needs_decision"
        assert entry["external_dimensions"]["dimensions"] == ADDED_NAMES
        assert entry["external_dimensions"]["action"] == "none"
        assert warehouse.statements("CREATE OR REPLACE VIEW") == []
        assert warehouse.statements("GRANT ") == []
        assert live.text == LIVE
        assert data["summary"]["needs_decision"] == 1
        assert data["summary"]["deployed"] == 0
        assert data["decisions_needed"] == [
            {
                "view": "fact_sales",
                "view_name": "main.default.fact_sales",
                "dimensions": ADDED_NAMES,
                "options": ["keep", "overwrite"],
                "how": data["decisions_needed"][0]["how"],
            }
        ]

    def test_ask_deploys_when_there_is_nothing_to_decide(self):
        live = LiveView(YAML)
        data = _run(MetricViewDeployerTool(external_dimensions="ask"), live.warehouse())
        assert data["deployment_results"]["fact_sales"]["status"] == "deployed"
        assert "decisions_needed" not in data


class TestTheSettingIsConfigurationOnly:
    def test_an_argument_cannot_turn_ask_into_overwrite(self):
        live = LiveView(LIVE)
        tool = MetricViewDeployerTool(external_dimensions="ask")
        data = _run(tool, live.warehouse(), external_dimensions="overwrite")
        assert data["deployment_results"]["fact_sales"]["status"] == "needs_decision"
        assert live.text == LIVE

    def test_an_unknown_value_is_an_error_and_nothing_runs(self):
        warehouse = FakeWarehouse([])
        data = _run(MetricViewDeployerTool(external_dimensions="kep"), warehouse)
        assert "Unknown external_dimensions" in data["error"]
        assert warehouse.calls == []


class TestDryRunIsALock:
    @pytest.mark.parametrize("policy", POLICIES)
    def test_a_configured_dry_run_sends_nothing(self, policy):
        warehouse = LiveView(LIVE).warehouse()
        tool = MetricViewDeployerTool(external_dimensions=policy, dry_run=True)
        data = _run(tool, warehouse, dry_run=False)
        assert warehouse.calls == []
        entry = data["deployment_results"]["fact_sales"]
        assert entry["status"] == "validated"
        assert entry["external_dimensions"] == {"policy": policy, "checked": False}
        assert data["summary"]["dry_run"] is True

    @pytest.mark.parametrize("policy", POLICIES)
    def test_a_dry_run_argument_sends_nothing(self, policy):
        warehouse = LiveView(LIVE).warehouse()
        tool = MetricViewDeployerTool(external_dimensions=policy)
        data = _run(tool, warehouse, dry_run=True)
        assert warehouse.calls == []
        assert data["deployment_results"]["fact_sales"]["status"] == "validated"
        assert "decisions_needed" not in data


class TestPublishHandoff:
    def test_off_by_default(self):
        data = _run(MetricViewDeployerTool(), LiveView(None).warehouse())
        assert "power_bi_publish_handoff" not in data

    def test_on_lists_the_deployed_views_and_says_it_is_guidance_only(self):
        tool = MetricViewDeployerTool(publish_handoff=True)
        warehouse = LiveView(None).warehouse()
        data = _run(tool, warehouse)
        section = data["power_bi_publish_handoff"]
        assert section["ready"] == ["main.default.fact_sales"]
        assert section["not_ready"] == []
        assert section["guidance_only"] is True
        assert "does not publish" in section["next_step"]
        assert "http" not in section["next_step"]
        # Nothing beyond the deploy's own statements was sent.
        assert all(
            any(k in c for k in ("CREATE", "DESCRIBE", "information_schema"))
            for c in warehouse.calls
        )

    def test_a_dry_run_has_no_handoff(self):
        tool = MetricViewDeployerTool(publish_handoff=True)
        data = _run(tool, FakeWarehouse([]), dry_run=True)
        assert "power_bi_publish_handoff" not in data

    def test_a_view_that_was_not_deployed_is_not_ready(self):
        tool = MetricViewDeployerTool(publish_handoff=True, external_dimensions="ask")
        data = _run(tool, LiveView(LIVE).warehouse())
        section = data["power_bi_publish_handoff"]
        assert section["ready"] == []
        assert section["not_ready"] == [
            {"view_name": "main.default.fact_sales", "reason": "status needs_decision"}
        ]
