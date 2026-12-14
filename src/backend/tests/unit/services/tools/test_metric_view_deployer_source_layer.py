"""The deployer creates the source layer before the metric views that read it.

The layer DDL comes from ``source_layer_ddl_json`` (headless) or from the generator's answer in
``ucmv_output`` (a flow, when the metric views read the layer). Nothing is created without DDL;
a dry run only lists the views; a metric view whose layer view is not in place names it.
"""

import json
from unittest.mock import Mock, patch

from src.services.tools.metric_view_deployer_tool import MetricViewDeployerTool
from src.services.tools.metric_view_deployer_utils.source_layer import refusal

DIM_DDL = (
    "CREATE OR REPLACE MATERIALIZED VIEW `cat`.`sch`.`src_dim` "
    "AS SELECT * FROM raw.dim"
)
FACT_DDL = "CREATE OR REPLACE VIEW `cat`.`sch`.`src_fact` AS SELECT * FROM raw.fact"
LAYER = {
    "Dim": {"ddl": DIM_DDL, "error": None},
    "Fact": {"ddl": FACT_DDL, "error": None},
}
SALES_YAML = (
    "version: 1.1\nsource: cat.sch.src_fact\n"
    "dimensions:\n  - name: region\n    expr: region\n"
    "measures:\n  - name: total\n    expr: SUM(amount)\n"
)
REGION_YAML = (
    "version: 1.1\nsource: cat.sch.src_dim\n"
    "dimensions:\n  - name: region\n    expr: region\n"
    "measures:\n  - name: n\n    expr: COUNT(1)\n"
)
SPECS = {"sales": SALES_YAML, "region": REGION_YAML}
BASE = {"catalog": "cat", "schema_name": "sch", "dry_run": False, "warehouse_id": "wh"}


def _runner(statements, fail=()):
    def run(sql):
        statements.append(sql)
        if any(name in sql for name in fail):
            return {"success": False, "error": "[UNRESOLVED_COLUMN] boom"}
        return {"success": True, "state": "SUCCEEDED", "data": None}

    return run


def _deploy(specs=SPECS, fail=(), **kwargs):
    statements: list[str] = []
    runner = _runner(statements, fail)
    with patch.object(
        MetricViewDeployerTool, "_open_session", lambda self, opts: (runner, None)
    ):
        out = MetricViewDeployerTool()._run(
            yaml_specs_json=json.dumps(specs),
            **{**BASE, **kwargs},
        )
    return json.loads(out), statements


def _layer_sql(statements):
    """The layer's statements: CREATE of a back-quoted name (a metric view has no back-quotes)."""
    return [s for s in statements if s.startswith("CREATE") and "`src_" in s]


def test_without_ddl_nothing_is_created_and_the_result_is_unchanged():
    data, statements = _deploy()
    assert "source_layer" not in data
    assert data["summary"]["deployed"] == 2
    assert not _layer_sql(statements)


def test_empty_ddl_object_means_no_layer():
    data, statements = _deploy(source_layer_ddl_json="{}")
    assert "source_layer" not in data
    assert not _layer_sql(statements)


def test_layer_is_created_before_the_metric_views_that_read_it():
    data, statements = _deploy(source_layer_ddl_json=json.dumps(LAYER))
    creates = [s for s in statements if s.startswith("CREATE")]
    first_view = next(i for i, s in enumerate(creates) if "$$" in s)
    layer_positions = [i for i, s in enumerate(creates) if "`src_" in s]
    assert len(layer_positions) == 2
    assert max(layer_positions) < first_view
    section = data["source_layer"]
    assert section["dry_run"] is False
    assert section["views"]["Dim"]["status"] == "deployed"
    assert section["views"]["Dim"]["view_name"] == "cat.sch.src_dim"
    assert section["views"]["Fact"]["status"] == "deployed"


def test_flow_answer_with_read_mode_supplies_the_layer():
    answer = {
        "yaml": SPECS,
        "source_layer_ddl": LAYER,
        "source_layer_read_mode": True,
    }
    data, statements = _deploy(ucmv_output=json.dumps(answer))
    assert data["source_layer"]["views"]["Dim"]["status"] == "deployed"
    assert len(_layer_sql(statements)) == 2


def test_flow_answer_without_read_mode_creates_no_layer():
    answer = {"yaml": SPECS, "source_layer_ddl": LAYER, "source_layer_read_mode": False}
    data, statements = _deploy(ucmv_output=json.dumps(answer))
    assert "source_layer" not in data
    assert not _layer_sql(statements)


def test_dry_run_lists_the_layer_views_and_opens_no_session():
    open_session = Mock(return_value=(None, "should not open"))
    with patch.object(MetricViewDeployerTool, "_open_session", open_session):
        out = MetricViewDeployerTool()._run(
            yaml_specs_json=json.dumps(SPECS),
            source_layer_ddl_json=json.dumps(LAYER),
            catalog="cat",
            schema_name="sch",
            dry_run=True,
        )
    data = json.loads(out)
    open_session.assert_not_called()
    assert data["source_layer"]["dry_run"] is True
    assert data["source_layer"]["views"]["Fact"] == {
        "status": "validated",
        "view_name": "cat.sch.src_fact",
    }
    assert data["summary"]["dry_run"] is True


def test_a_failed_layer_view_is_named_on_the_metric_view_that_reads_it():
    data, _ = _deploy(source_layer_ddl_json=json.dumps(LAYER), fail=("`src_dim`",))
    section = data["source_layer"]
    assert section["views"]["Dim"]["status"] == "error"
    assert "UNRESOLVED_COLUMN" in section["views"]["Dim"]["message"]
    region = data["deployment_results"]["region"]
    assert list(region["source_layer_failed"]) == ["cat.sch.src_dim"]
    assert "source_layer_failed" not in data["deployment_results"]["sales"]
    assert data["deployment_results"]["sales"]["status"] == "deployed"


def test_a_statement_that_fails_the_check_is_not_sent():
    bad = {
        "Dim": {"ddl": DIM_DDL, "error": None},
        "Fact": {
            "ddl": "CREATE OR REPLACE VIEW `cat`.`sch`.`src_fact` AS SELECT 1; "
            "DROP TABLE cat.sch.x",
            "error": None,
        },
    }
    data, statements = _deploy(source_layer_ddl_json=json.dumps(bad))
    assert not any("DROP" in s for s in statements)
    fact = data["source_layer"]["views"]["Fact"]
    assert fact["status"] == "error"
    assert fact["message"] == "not sent: it holds more than one statement"
    assert data["deployment_results"]["sales"]["source_layer_failed"]


def test_invalid_json_is_an_error_and_nothing_runs():
    data, statements = _deploy(source_layer_ddl_json="[not json")
    assert "Invalid JSON in source_layer_ddl_json" in data["error"]
    assert not statements


def test_catalog_remap_applies_to_the_layer_ddl():
    data, statements = _deploy(
        source_layer_ddl_json=json.dumps(LAYER),
        catalog_remap=json.dumps({"cat": "prod"}),
    )
    assert any(
        s.startswith("CREATE") and "`prod`.`sch`.`src_dim`" in s for s in statements
    )
    assert data["source_layer"]["views"]["Dim"]["view_name"] == "prod.sch.src_dim"


def test_refusal_passes_a_plain_view_and_names_what_it_refuses():
    assert refusal(FACT_DDL) is None
    assert (
        refusal("CREATE VIEW `a`.`b`.`c` AS SELECT `Update`, 'DELETE' AS x FROM t")
        is None
    )
    assert refusal("SELECT 1").startswith("it is not a CREATE")
    assert refusal("CREATE TABLE a.b.c (x INT)").startswith("it is not a CREATE")
    assert (
        refusal(FACT_DDL + "; DROP TABLE a.b.c") == "it holds more than one statement"
    )
    assert refusal("CREATE VIEW a.b.c AS SELECT 1 -- ok\nUPDATE x SET y=1") == (
        "it holds UPDATE"
    )
