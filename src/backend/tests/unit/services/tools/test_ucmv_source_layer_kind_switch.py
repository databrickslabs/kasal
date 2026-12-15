"""The source layer's view of a name can change kind between runs (a materialized view from an
earlier run, a plain view now, or the reverse). Databricks does not replace one kind with the
other, so the view of the other kind is dropped first, by its own exact name. The loop also
defaults its source layer to plain views unless the config sets the key."""

import json
from unittest.mock import patch

from src.services.tools.metric_view_deployer_tool import MetricViewDeployerTool
from src.services.tools.ucmv_iterative_recon import (
    loop_config_json,
    run_iterative_ucmv_generation,
)
from src.services.tools.ucmv_recon_source_layer import deploy_changed_views

DDL = {
    "C_Dim_calendar": {
        "ddl": "CREATE OR REPLACE VIEW `cat`.`sch`.`c_dim_calendar` AS SELECT 1",
        "error": None,
    },
    "Fact": {
        "ddl": "CREATE OR REPLACE VIEW `cat`.`sch`.`fact` AS SELECT * FROM `cat`.`sch`.`c_dim_calendar`"
    },
    "Sheet1": {"ddl": "", "error": "Excel source: load a snapshot first"},
}
MAT_FACT = {
    "ddl": "CREATE OR REPLACE MATERIALIZED VIEW `cat`.`sch`.`fact` AS SELECT 1",
    "error": None,
}
BASE = {"catalog": "cat", "schema_name": "sch", "warehouse_id": "wh"}


def _session_with_kinds(statements, kinds, fail_drop=False):
    """A session whose information_schema answers ``kinds`` ({view name: table_type}) and whose
    DROP statements can be made to fail."""

    def runner(sql):
        statements.append(sql)
        if "information_schema.tables" in sql:
            rows = [[name, kind] for name, kind in kinds.items()]
            return {"success": True, "data": {"result": {"data_array": rows}}}
        if sql.startswith("DROP ") and fail_drop:
            return {"success": False, "error": "[INSUFFICIENT_PRIVILEGES] denied"}
        return {"success": True}

    return lambda self, opts: (runner, None)


def _drops(statements):
    return [s for s in statements if s.startswith("DROP ")]


def test_an_existing_materialized_view_is_dropped_before_a_plain_view_is_created():
    statements = []
    with patch.object(
        MetricViewDeployerTool,
        "_open_session",
        _session_with_kinds(statements, {"fact": "MATERIALIZED_VIEW"}),
    ):
        report, _ = deploy_changed_views(MetricViewDeployerTool(), DDL, {}, {}, BASE)
    fact_statements = [s for s in statements if "`fact`" in s]
    assert fact_statements[0] == "DROP MATERIALIZED VIEW IF EXISTS `cat`.`sch`.`fact`"
    assert fact_statements[1].startswith("CREATE OR REPLACE VIEW `cat`.`sch`.`fact`")
    assert report["dropped"] == {"Fact": "MATERIALIZED_VIEW"}


def test_an_existing_plain_view_is_dropped_before_a_materialized_view_is_created():
    statements = []
    layer = {**DDL, "Fact": MAT_FACT}
    with patch.object(
        MetricViewDeployerTool,
        "_open_session",
        _session_with_kinds(statements, {"fact": "VIEW"}),
    ):
        report, _ = deploy_changed_views(MetricViewDeployerTool(), layer, {}, {}, BASE)
    assert "DROP VIEW IF EXISTS `cat`.`sch`.`fact`" in _drops(statements)
    assert report["dropped"] == {"Fact": "VIEW"}


def test_the_same_kind_is_not_dropped():
    statements = []
    layer = {**DDL, "Fact": MAT_FACT}
    with patch.object(
        MetricViewDeployerTool,
        "_open_session",
        _session_with_kinds(
            statements, {"fact": "MATERIALIZED_VIEW", "c_dim_calendar": "VIEW"}
        ),
    ):
        report, _ = deploy_changed_views(MetricViewDeployerTool(), layer, {}, {}, BASE)
    assert _drops(statements) == []
    assert report["dropped"] == {}


def test_the_drop_is_limited_to_the_layer_views_own_names():
    statements = []
    kinds = {
        "fact": "MATERIALIZED_VIEW",
        "c_dim_calendar": "MATERIALIZED_VIEW",
        "unrelated_table_view": "MATERIALIZED_VIEW",
    }
    with patch.object(
        MetricViewDeployerTool,
        "_open_session",
        _session_with_kinds(statements, kinds),
    ):
        deploy_changed_views(MetricViewDeployerTool(), DDL, {}, {}, BASE)
    assert _drops(statements) == [
        "DROP MATERIALIZED VIEW IF EXISTS `cat`.`sch`.`c_dim_calendar`",
        "DROP MATERIALIZED VIEW IF EXISTS `cat`.`sch`.`fact`",
    ]
    assert not any("unrelated" in s for s in statements)


def test_the_cycle_note_names_the_views_dropped_first():
    from src.services.tools.ucmv_recon_source_layer import deploy_layer_once

    statements = []
    state = {"ddl": DDL, "fingerprints": {}, "report": {}}
    with patch.object(
        MetricViewDeployerTool,
        "_open_session",
        _session_with_kinds(statements, {"fact": "MATERIALIZED_VIEW"}),
    ):
        note = deploy_layer_once(MetricViewDeployerTool(), state, BASE)
    assert note == (
        "source layer: 2 of 3 views created; dropped first (other kind): Fact"
    )


def test_a_failed_drop_is_that_views_failure_and_its_create_is_not_sent():
    statements = []
    with patch.object(
        MetricViewDeployerTool,
        "_open_session",
        _session_with_kinds(statements, {"fact": "MATERIALIZED_VIEW"}, fail_drop=True),
    ):
        report, _ = deploy_changed_views(MetricViewDeployerTool(), DDL, {}, {}, BASE)
    assert "drop" in report["failures"]["Fact"].lower()
    assert not any(
        s.startswith("CREATE OR REPLACE VIEW `cat`.`sch`.`fact`") for s in statements
    )
    assert "Fact" not in report["deployed"]


def test_the_loop_config_defaults_to_plain_views_unless_the_key_is_set():
    assert (
        json.loads(
            loop_config_json({"config_json": '{"read_from_source_layer": true}'})
        )["source_layer_materialized"]
        is False
    )
    assert (
        loop_config_json({"config_json": '{"source_layer_materialized": true}'}) is None
    )
    assert (
        loop_config_json({"config_json": '{"source_layer_materialized": false}'})
        is None
    )
    assert loop_config_json({"config_json": "not json"}) is None


class _CapturingGenerator:
    def __init__(self):
        self.configs: list[dict] = []

    def _run(self, **kwargs):
        self.configs.append(json.loads(kwargs["config_json"]))
        return json.dumps(
            {
                "yaml": {"Fact": "yaml"},
                "pbi_ucmv_mapping": {"Fact": "mapping"},
                "source_layer_ddl": DDL,
            }
        )


class _Reconciler:
    def _run(self, **kwargs):
        return json.dumps(
            {"views": {}, "overall": {"cells_total": 2, "overall_cell_pct": 50.0}}
        )


def test_the_generator_of_the_loop_receives_the_plain_default():
    generator = _CapturingGenerator()
    with (
        patch.object(
            MetricViewDeployerTool,
            "_open_session",
            _session_with_kinds([], {}),
        ),
        patch.object(
            MetricViewDeployerTool,
            "_run",
            lambda self, **k: json.dumps(
                {"deployment_results": {"Fact": {"status": "deployed"}}}
            ),
        ),
    ):
        run_iterative_ucmv_generation(
            generator=generator,
            deployer=MetricViewDeployerTool(),
            reconciler=_Reconciler(),
            gen_kwargs={
                "config_json": json.dumps(
                    {"read_from_source_layer": True, "use_source_columns": False}
                )
            },
            deploy_kwargs=BASE,
            max_cycles=1,
        )
    assert generator.configs[0]["source_layer_materialized"] is False
    assert generator.configs[0]["read_from_source_layer"] is True
