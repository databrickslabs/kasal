"""The verify-numbers loop creates the source layer before the metric views (read mode), in
dependency order, once per DDL change, and reports every view it could not create."""

import json
from unittest.mock import patch

from src.services.tools.metric_view_deployer_tool import MetricViewDeployerTool
from src.services.tools.ucmv_iterative_recon import run_iterative_ucmv_generation
from src.services.tools.ucmv_recon_source_layer import (
    deploy_source_layer,
    planned_views,
)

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


def _session(statements, fail_on=()):
    def runner(sql):
        statements.append(sql)
        if any(name in sql for name in fail_on) and sql.startswith(
            "CREATE OR REPLACE VIEW"
        ):
            return {"success": False, "error": "[TABLE_OR_VIEW_NOT_FOUND] udm.x"}
        return {"success": True}

    return lambda self, opts: (runner, None)


def test_views_are_read_from_the_ddl_and_unemitted_ones_are_named():
    views, failures = planned_views(DDL)
    assert views["Fact"][0] == "`cat`.`sch`.`fact`"
    assert failures == {"Sheet1": "not emitted: Excel source: load a snapshot first"}


def test_dependencies_first_and_a_failure_does_not_stop_the_rest():
    statements = []
    with patch.object(
        MetricViewDeployerTool,
        "_open_session",
        _session(statements, fail_on=("`fact`",)),
    ):
        report = deploy_source_layer(
            MetricViewDeployerTool(),
            DDL,
            {"catalog": "cat", "schema_name": "sch", "warehouse_id": "wh"},
        )
    creates = [s for s in statements if s.startswith("CREATE OR REPLACE VIEW")]
    assert "c_dim_calendar" in creates[0] and "`fact`" in creates[1]
    assert statements[0].startswith("CREATE SCHEMA IF NOT EXISTS")
    assert report["deployed"] == ["C_Dim_calendar"]
    assert set(report["failures"]) == {"Fact", "Sheet1"}


class _Generator:
    def __init__(self):
        self.calls = 0

    def _run(self, **kwargs):
        self.calls += 1
        return json.dumps(
            {
                "yaml": {"Fact": "yaml"},
                "pbi_ucmv_mapping": {"Fact": "mapping"},
                "source_layer_ddl": DDL,
            }
        )


def test_in_read_mode_the_loop_creates_the_source_layer_once_and_reports_it():
    statements, deploys = [], []

    def fake_deploy(self, **kwargs):
        deploys.append(kwargs)
        return json.dumps({"deployment_results": {"Fact": {"status": "deployed"}}})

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

    with (
        patch.object(MetricViewDeployerTool, "_open_session", _session(statements)),
        patch.object(MetricViewDeployerTool, "_run", fake_deploy),
    ):
        out = run_iterative_ucmv_generation(
            generator=_Generator(),
            deployer=MetricViewDeployerTool(),
            reconciler=_Reconciler(),
            gen_kwargs={"config_json": json.dumps({"read_from_source_layer": True})},
            deploy_kwargs={
                "catalog": "cat",
                "schema_name": "sch",
                "warehouse_id": "wh",
            },
            max_cycles=2,
        )
    creates = [s for s in statements if s.startswith("CREATE OR REPLACE VIEW")]
    assert len(creates) == 2  # unchanged DDL in cycle 2 is not deployed again
    assert len(deploys) == 2
    cycle = out["cycles"][0]
    assert cycle["note"].startswith("source layer: 2 of 3 views created")
    assert "source_layer:Sheet1" in cycle["deploy_failures"]


def test_without_read_mode_the_source_layer_is_left_alone():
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
        run_iterative_ucmv_generation(
            generator=_Generator(),
            deployer=MetricViewDeployerTool(),
            reconciler=type(
                "R",
                (),
                {"_run": lambda self, **k: json.dumps({"views": {}, "overall": {}})},
            )(),
            max_cycles=1,
        )
    assert statements == []


def test_settings_from_the_generator_configuration_reach_the_loop():
    """In a crew, config_json (read mode, join_key_map) and the model ids sit in the tool's
    configuration, not in the call. The field run went without a source layer because of that.
    """
    from src.services.tools import ucmv_iterative_recon as mod

    class _Gen:
        _default_config = {
            "warehouse_id": "wh",
            "config_json": json.dumps({"read_from_source_layer": True}),
            "dataset_id": "ds",
            "workspace_id": "ws",
        }

        def _run(self, **kwargs):
            return "{}"

    with (
        patch.object(mod, "run_iterative_ucmv_generation", return_value={}) as loop,
        patch("src.services.tools.ucmv_reconciliation_tool.UCMVReconciliationTool"),
    ):
        mod.run_from_generator(_Gen(), {})
    settings = loop.call_args.kwargs["settings"]
    assert json.loads(settings["config_json"])["read_from_source_layer"] is True
    assert (settings["dataset_id"], settings["workspace_id"]) == ("ds", "ws")
    assert mod._read_mode(settings) is True


# ── a request that fails on the way does not end the loop ────────────────────


def _flaky_session(statements, timeouts_for, error=None):
    """A session whose runner raises on the first ``timeouts_for[name]`` attempts of a view."""
    import requests

    seen: dict[str, int] = {}

    def runner(sql):
        statements.append(sql)
        for name, times in timeouts_for.items():
            if name in sql and sql.startswith("CREATE OR REPLACE VIEW"):
                seen[name] = seen.get(name, 0) + 1
                if seen[name] <= times:
                    raise error or requests.ReadTimeout(
                        "Read timed out. (read timeout=60)"
                    )
        return {"success": True}

    return lambda self, opts: (runner, None)


def _deploy(statements, session):
    with patch.object(MetricViewDeployerTool, "_open_session", session):
        return deploy_source_layer(
            MetricViewDeployerTool(),
            DDL,
            {"catalog": "cat", "schema_name": "sch", "warehouse_id": "wh"},
        )


def test_a_statement_that_times_out_once_is_sent_again():
    statements = []
    report = _deploy(statements, _flaky_session(statements, {"c_dim_calendar` AS": 1}))
    assert report["deployed"] == ["C_Dim_calendar", "Fact"]
    assert set(report["failures"]) == {"Sheet1"}
    assert sum("c_dim_calendar` AS" in s for s in statements) == 2


def test_a_statement_that_times_out_twice_fails_alone_and_the_rest_goes_on():
    statements = []
    report = _deploy(statements, _flaky_session(statements, {"`fact` AS": 5}))
    assert report["deployed"] == ["C_Dim_calendar"]
    assert report["failures"]["Fact"] == "the request timed out twice (ReadTimeout)"
    assert sum("`fact` AS" in s for s in statements) == 2  # one retry, not more


def test_a_broken_connection_is_that_views_failure_and_is_not_repeated_here():
    import requests

    statements = []
    session = _flaky_session(
        statements, {"`fact` AS": 5}, error=requests.ConnectionError("reset")
    )
    report = _deploy(statements, session)
    assert report["failures"]["Fact"] == "the request failed (ConnectionError)"
    assert sum("`fact` AS" in s for s in statements) == 1


def test_the_loop_survives_a_timeout_and_its_answer_names_the_view_that_was_skipped():
    """The field run: one read timeout left the loop, the run fell back to single-pass and
    ended COMPLETED without a word."""
    statements = []

    def fake_deploy(self, **kwargs):
        return json.dumps({"deployment_results": {"Fact": {"status": "deployed"}}})

    reconciler = type(
        "R",
        (),
        {
            "_run": lambda self, **k: json.dumps(
                {"views": {}, "overall": {"cells_total": 2, "overall_cell_pct": 100.0}}
            )
        },
    )()
    with (
        patch.object(
            MetricViewDeployerTool,
            "_open_session",
            _flaky_session(statements, {"`fact` AS": 5}),
        ),
        patch.object(MetricViewDeployerTool, "_run", fake_deploy),
    ):
        out = run_iterative_ucmv_generation(
            generator=_Generator(),
            deployer=MetricViewDeployerTool(),
            reconciler=reconciler,
            gen_kwargs={"config_json": json.dumps({"read_from_source_layer": True})},
            deploy_kwargs={
                "catalog": "cat",
                "schema_name": "sch",
                "warehouse_id": "wh",
            },
            max_cycles=1,
        )
    assert out["stop_reason"] == "target_reached"  # the loop ran to its end
    failures = out["cycles"][0]["deploy_failures"]
    assert failures["source_layer:Fact"] == "the request timed out twice (ReadTimeout)"
    assert out["warnings"] == [
        "source layer: 2 view(s) not created (Fact, Sheet1); the metric views that read "
        "them were not deployed or compared — see cycles[].deploy_failures for each reason",
        # The fake reconciler reports no entry for the view: it says so, by name.
        "reconciliation: 1 of 1 view(s) not compared with Power BI (Fact) — see "
        "reconciliation_status for each reason",
    ]


def test_a_loop_that_compared_nothing_says_so_and_a_clean_one_has_no_warning():
    from src.services.tools.ucmv_iterative_recon import run_problems

    assert run_problems({}, "target_reached") == []
    assert run_problems({"deployed": ["a"], "failures": {}}, "max_cycles") == []
    (text,) = run_problems({}, "deploy_failed")
    assert "no metric view was deployed" in text and "deploy_failed" in text
    (text,) = run_problems({}, "no_recon")
    assert "no cell was compared with Power BI" in text
    many = {"failures": {f"t{i}": "x" for i in range(8)}}
    (text,) = run_problems(many, "converged")
    assert "8 view(s) not created (t0, t1, t2, t3, t4 and 3 more)" in text
