"""The loop's source layer is deployed per view: a view whose DDL did not change is not created
again, and a view whose DDL changed is the only one sent (the loop's probe pass and its first
real cycle emit different DDL, because the real columns change calculated columns and renames).
"""

import json
from unittest.mock import patch

from src.services.tools.metric_view_deployer_tool import MetricViewDeployerTool
from src.services.tools.ucmv_iterative_recon import run_iterative_ucmv_generation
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
FACT_CHANGED = {
    **DDL,
    "Fact": {
        "ddl": "CREATE OR REPLACE VIEW `cat`.`sch`.`fact` AS SELECT 2 AS x",
        "error": None,
    },
}
BASE = {"catalog": "cat", "schema_name": "sch", "warehouse_id": "wh"}


def _session(statements):
    def runner(sql):
        statements.append(sql)
        return {"success": True}

    return lambda self, opts: (runner, None)


def _created(statements):
    return [s for s in statements if s.startswith("CREATE OR REPLACE VIEW")]


def test_a_second_deploy_of_unchanged_views_sends_no_view_statement():
    statements = []
    with patch.object(MetricViewDeployerTool, "_open_session", _session(statements)):
        report, fingerprints = deploy_changed_views(
            MetricViewDeployerTool(), DDL, {}, {}, BASE
        )
        first = len(_created(statements))
        again, _ = deploy_changed_views(
            MetricViewDeployerTool(), DDL, report, fingerprints, BASE
        )
    assert first == 2  # the emitted views; "Sheet1" has no DDL and is not sent
    assert len(_created(statements)) == first
    assert again == report


def test_a_changed_view_is_the_only_one_created_again():
    statements = []
    with patch.object(MetricViewDeployerTool, "_open_session", _session(statements)):
        report, fingerprints = deploy_changed_views(
            MetricViewDeployerTool(), DDL, {}, {}, BASE
        )
        before = len(_created(statements))
        report, _ = deploy_changed_views(
            MetricViewDeployerTool(), FACT_CHANGED, report, fingerprints, BASE
        )
    sent = _created(statements)[before:]
    assert len(sent) == 1
    assert "SELECT 2 AS x" in sent[0]
    assert report["deployed"] == ["C_Dim_calendar", "Fact"]


def test_a_view_not_attempted_because_no_session_is_sent_on_the_next_call():
    statements = []
    no_session = lambda self, opts: (None, "warehouse not reachable")  # noqa: E731
    with patch.object(MetricViewDeployerTool, "_open_session", no_session):
        report, fingerprints = deploy_changed_views(
            MetricViewDeployerTool(), DDL, {}, {}, BASE
        )
    # Only "Sheet1" is decided (it is not emitted, with or without a session); the two views
    # that needed a session are not recorded, so they are sent on the next call.
    assert set(fingerprints) == {"Sheet1"}
    assert report["failures"]["_session"] == "warehouse not reachable"
    with patch.object(MetricViewDeployerTool, "_open_session", _session(statements)):
        report, _ = deploy_changed_views(
            MetricViewDeployerTool(), DDL, report, fingerprints, BASE
        )
    assert len(_created(statements)) == 2
    assert report["deployed"] == ["C_Dim_calendar", "Fact"]
    assert set(report["failures"]) == {"Sheet1"}


class _TwoDdlGenerator:
    """The first cycle emits DDL, the second emits the same DDL with one view changed."""

    def __init__(self):
        self.calls = 0

    def _run(self, **kwargs):
        self.calls += 1
        ddl = DDL if self.calls == 1 else FACT_CHANGED
        return json.dumps(
            {
                "yaml": {"Fact": "yaml"},
                "pbi_ucmv_mapping": {"Fact": "mapping"},
                "source_layer_ddl": ddl,
            }
        )


class _Reconciler:
    def __init__(self):
        self.n = 0

    def _run(self, **kwargs):
        self.n += 1
        return json.dumps(
            {
                "views": {},
                "overall": {"cells_total": 2, "overall_cell_pct": 50.0 + self.n},
            }
        )


def test_the_loop_creates_only_the_view_whose_ddl_changed_between_cycles():
    statements = []
    with (
        patch.object(MetricViewDeployerTool, "_open_session", _session(statements)),
        patch.object(
            MetricViewDeployerTool,
            "_run",
            lambda self, **k: json.dumps(
                {"deployment_results": {"Fact": {"status": "deployed"}}}
            ),
        ),
    ):
        out = run_iterative_ucmv_generation(
            generator=_TwoDdlGenerator(),
            deployer=MetricViewDeployerTool(),
            reconciler=_Reconciler(),
            gen_kwargs={
                "config_json": json.dumps(
                    {"read_from_source_layer": True, "use_source_columns": False}
                )
            },
            deploy_kwargs=BASE,
            max_cycles=2,
        )
    created = [s.split("`")[5] for s in _created(statements)]
    assert created == ["c_dim_calendar", "fact", "fact"]
    assert out["cycles"][1]["note"].startswith("source layer: 2 of 3 views created")
