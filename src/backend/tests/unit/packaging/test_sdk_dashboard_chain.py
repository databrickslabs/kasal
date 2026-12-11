"""The dashboard as part of the headless migration (`dashboard: true` on deploy).

The scaffold `kasal init` writes is run against a fake server: the runner, the
output writer, the hand-over between runs and the command's report are the
real ones; only the tools' answers are made up.
"""

import json
from pathlib import Path
from typing import Any

import pytest
import yaml
from kasal import cli
from kasal.sdk import runner, validation
from kasal.sdk.client import ApprovalRequired
from kasal.sdk.dashboard_chain import DASHBOARD_STEPS, chained
from kasal.sdk.secrets import output_references
from kasal.sdk.settings import load_settings

from tests.unit.packaging.test_sdk_runner import FakeClient, execute

MIGRATION = ["config", "generate", "deploy"]
DRY = "\n        dry_run: true\n"
REAL = "\n        dry_run: false\n"
VIEW = "main.example_schema.sales"

CONFIG = {
    "proposed_config": {"catalog": "main"},
    "measures_json": [],
    "mquery_json": [],
    "relationships_json": [],
    "visual_usage_index": {},
    "implicit_column_measures": [],
    "report_scope": {},
}
YAML = "version: 1.1\nsource: main.example_schema.fact_sales\nmeasures: []\n"
GENERATE = {"yaml": {"sales": YAML}, "sql": {"sales": "CREATE VIEW sales"}}
DEPLOY = {
    "deployment_results": {
        "sales": {"status": "deployed", "view_name": VIEW},
        "returns": {"status": "skipped", "message": "empty definition"},
    },
    "summary": {"deployed": 1, "skipped": 1},
    "yaml": {"sales": YAML, "returns": ""},
}
REPORT = {
    "reports": [{"report_id": "r1", "pages": []}],
    "summary": {"reports_analyzed": 1, "total_visuals": 2},
}
MAPPING = {
    "visual_mappings": [
        {"visual_id": "v1", "page_name": "Overview", "ucmv_view": VIEW},
        {"visual_id": "v2", "page_name": "Overview", "ucmv_view": None},
    ],
    "summary": {"total_visuals": 2, "mapped": 1, "unmapped": 1},
}
DASHBOARD = {
    "dashboard_id": "d-1",
    "dashboard_url": "https://example.com/sql/dashboardsv3/d-1",
    "display_name": "Migrated Power BI report",
    "parent_path": "/Workspace/Shared",
    "path": "/Workspace/Shared/Migrated Power BI report.lvdash.json",
    "status": "created",
    "published": True,
    "visual_coverage": {
        "total": 2,
        "by_status": {"mapped": 1, "unmapped": 1},
        "migrated_pct": 50.0,
    },
    "visual_outcomes": [
        {"visual_id": "v1", "page": "Overview", "status": "mapped"},
        {"visual_id": "v2", "page": "Overview", "status": "unmapped"},
    ],
    "coverage_report": "## Dashboard Rebuild Coverage\n\n| Overview | v2 | unmapped |",
}
ANSWERS = {
    "UCMV — Generate Pipeline Config (API-Direct)": CONFIG,
    "UC Metric View Generator — JSON Mode": GENERATE,
    "Metric View Deployer": DEPLOY,
    "PBI Report References": REPORT,
    "PBI Visual-UCMV Mapper": MAPPING,
    "Databricks Dashboard Creator": DASHBOARD,
}


class CrewClient(FakeClient):
    """Answers each crew with its tool's answer; may stop one crew at a gate."""

    def __init__(self, answers: dict[str, Any], gate: str = "") -> None:
        super().__init__()
        self.answers = answers
        self.gate = gate

    def _record(self, execution_id: str) -> dict[str, Any]:
        record = super()._record(execution_id)
        # A model's crew is saved as "<crew> [<model>]".
        crew = self.started[execution_id].split(" [")[0]
        if crew in self.answers and crew != self.gate:
            answer = self.answers[crew]
            record["result"] = answer if isinstance(answer, str) else json.dumps(answer)
        return record

    async def wait(self, execution_id: str, **options: Any) -> dict[str, Any]:
        if self.gate and self.started[execution_id] == self.gate:
            self.calls.append(("wait", (execution_id, options["auto_approve"])))
            if not options["auto_approve"]:
                raise ApprovalRequired(execution_id, [7])
        return await super().wait(execution_id, **options)

    def overlay(self, crew: str, tool: str) -> dict[str, Any]:
        """The tool settings the crew was imported with."""
        defn = next(d for d in self.imported if d.name == crew)
        for node in defn.raw["nodes"]:
            config = (node.get("data", {}).get("tool_configs") or {}).get(tool)
            if config:
                return config
        raise AssertionError(f"{crew} has no settings for {tool}")


def code_of(argv: list[str]) -> int:
    try:
        cli.main(argv)
    except SystemExit as exit_:
        return int(exit_.code or 0)
    return 0


@pytest.fixture
def scaffold(tmp_path: Path) -> Path:
    assert code_of(["init", str(tmp_path / "project")]) == 0
    return tmp_path / "project"


def real_deploy(scaffold: Path) -> Any:
    """The scaffold with the deploy run switched to a real deploy."""
    path = scaffold / "kasal.yml"
    text = path.read_text()
    # The first setting `dry_run: true` is the deploy run's (the second is
    # benchmark_check's); the comments above it name it too.
    path.write_text(text.replace(DRY, REAL, 1))
    return load_settings(path, env={}, variables={"warehouse_id": "wh-1"})


# --------------------------------------------------------------- the scaffold


def test_the_scaffold_chains_the_dashboard_after_the_deploy(scaffold: Path) -> None:
    raw = yaml.safe_load((scaffold / "kasal.yml").read_text())
    settings = load_settings(scaffold / "kasal.yml", env={})

    assert raw["runs"]["deploy"]["dashboard"] is True
    assert settings.runs["deploy"].dashboard is True
    assert all(step in settings.runs for step in DASHBOARD_STEPS)
    assert not any(settings.runs[step].dashboard for step in DASHBOARD_STEPS)


def test_the_dashboard_steps_read_the_runs_own_files_and_no_typed_name(
    scaffold: Path,
) -> None:
    settings = load_settings(scaffold / "kasal.yml", env={})

    def reads(run: str) -> list[tuple[str, str]]:
        found = output_references(settings.runs[run].tool_configs)
        return [(name, file) for _, name, file in found]

    assert reads("dashboard_report") == []
    assert reads("dashboard_mapping") == [
        ("dashboard_report", "report_references.json"),
        ("deploy", "deployed_views.json"),
    ]
    assert reads("dashboard_publish") == [("dashboard_mapping", "visual_mappings.json")]
    report = settings.runs["dashboard_report"].tool_configs[
        "Power BI Report References Tool"
    ]
    assert report["output_format"] == "json"
    for step in DASHBOARD_STEPS:
        (options,) = settings.runs[step].tool_configs.values()
        assert options["result_as_answer"] is True, step
    creator = settings.runs["dashboard_publish"].tool_configs[
        "Databricks Dashboard Creator"
    ]
    assert creator["parent_path"] == "${var:dashboard_folder}"
    assert creator["warehouse_id"] == "${var:warehouse_id}"


def test_a_dry_run_adds_no_dashboard_step_and_says_why(scaffold: Path) -> None:
    settings = load_settings(scaffold / "kasal.yml", env={})

    names, notes = chained(settings, MIGRATION)

    assert names == MIGRATION
    assert len(notes) == 1 and "deploy: no dashboard" in notes[0]
    assert "dry_run: false" in notes[0]


def test_a_real_deploy_is_followed_by_the_three_steps(scaffold: Path) -> None:
    settings = real_deploy(scaffold)

    assert chained(settings, MIGRATION) == ([*MIGRATION, *DASHBOARD_STEPS], [])
    # A step named on the command line is not added a second time.
    assert chained(settings, [*MIGRATION, "dashboard_report"])[0] == [
        *MIGRATION,
        "dashboard_mapping",
        "dashboard_publish",
        "dashboard_report",
    ]
    # Validation checks what the run would execute: nothing blocks.
    problems = validation.validate(settings, MIGRATION)
    assert [p for p in problems if p.blocking] == []


def test_dashboard_false_leaves_the_migration_as_it_was(scaffold: Path) -> None:
    path = scaffold / "kasal.yml"
    path.write_text(
        path.read_text()
        .replace(DRY, REAL, 1)
        .replace("dashboard: true", "dashboard: false")
    )
    settings = load_settings(path, env={}, variables={"warehouse_id": "wh-1"})

    assert chained(settings, MIGRATION) == (MIGRATION, [])


def test_the_cli_validates_and_names_the_chained_steps(
    scaffold: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    real_deploy(scaffold)
    argv = ["validate", "-f", str(scaffold / "kasal.yml"), "--var", "warehouse_id=w"]

    assert code_of([*argv, *MIGRATION]) == 0
    assert (
        "OK: config, generate, deploy, dashboard_report, dashboard_mapping, "
        "dashboard_publish" in capsys.readouterr().out
    )


def test_dashboard_true_off_the_deploy_run_or_without_the_steps_blocks(
    scaffold: Path,
) -> None:
    path = scaffold / "kasal.yml"
    text = path.read_text().replace(
        "    timeout_minutes: 180       # longer",
        "    dashboard: true\n    timeout_minutes: 180       # longer",
        1,
    )
    path.write_text(text)
    settings = load_settings(path, env={})

    found = [
        p for p in validation.validate(settings, ["config", "generate"]) if p.blocking
    ]
    assert any(
        p.run == "generate" and "move the setting to the deploy run" in p.message
        for p in found
    )

    raw = yaml.safe_load(real_deploy(scaffold).path.read_text())
    del raw["runs"]["dashboard_mapping"]
    path.write_text(yaml.safe_dump(raw, sort_keys=False))
    settings = load_settings(path, env={}, variables={"warehouse_id": "wh-1"})
    found = [p for p in validation.validate(settings, MIGRATION) if p.blocking]
    assert any("the file has no dashboard_mapping" in p.message for p in found)


# ------------------------------------------------------------- the command


def test_one_command_runs_the_migration_and_the_dashboard(
    scaffold: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    settings = real_deploy(scaffold)
    client = CrewClient(ANSWERS)

    outcomes, events = execute(settings, MIGRATION, client)

    assert [(o.name, o.status) for o in outcomes] == [
        (name, "COMPLETED") for name in (*MIGRATION, *DASHBOARD_STEPS)
    ]
    out = settings.output_dir
    # The deploy hands on the views it created, and only those.
    deployed = json.loads((out / "deploy" / "deployed_views.json").read_text())
    assert deployed["deployment_results"] == {
        "sales": {"status": "deployed", "view_name": VIEW}
    }
    assert set(deployed["yaml"]) == {"sales"}
    # ... and the mapper is given exactly that file, and the report as read.
    mapper = client.overlay("PBI Visual-UCMV Mapper", "PBI Visual-UCMV Mapper")
    assert mapper["ucmv_output"] == (out / "deploy" / "deployed_views.json").read_text()
    assert json.loads(mapper["report_references_json"]) == REPORT
    creator = client.overlay(
        "Databricks Dashboard Creator", "Databricks Dashboard Creator"
    )
    assert json.loads(creator["visual_mappings_json"]) == MAPPING
    assert creator["warehouse_id"] == "wh-1"
    # The approvals follow the runs' own setting: nothing is approved unasked.
    waits = [args for call, args in client.calls if call == "wait"]
    assert len(waits) == 6 and all(approve is False for _, approve in waits)

    # The dashboard is named, with its path, in the progress and the outcome.
    made = outcomes[-1].dashboard
    assert made is not None
    assert made.display_name == "Migrated Power BI report"
    assert made.path == "/Workspace/Shared/Migrated Power BI report.lvdash.json"
    assert made.coverage_file == out / "dashboard_publish" / "coverage.md"
    assert any(
        "Dashboard: 'Migrated Power BI report' at /Workspace" in e for e in events
    )
    assert outcomes[-1].as_dict()["dashboard"]["path"] == made.path

    # The command's report says the same.
    assert cli._report_runs(settings, [*MIGRATION, *DASHBOARD_STEPS], outcomes, False)
    printed = capsys.readouterr().out
    line = next(text for text in printed.splitlines() if text.startswith("Dashboard:"))
    assert "'Migrated Power BI report'" in line
    assert "/Workspace/Shared/Migrated Power BI report.lvdash.json" in line
    assert "2 visual(s), 50 % rebuilt: 1 mapped, 1 unmapped" in line
    assert "coverage.md" in line


def test_a_report_that_maps_in_part_publishes_and_lists_the_rest(
    scaffold: Path,
) -> None:
    settings = real_deploy(scaffold)

    outcomes, _ = execute(settings, MIGRATION, CrewClient(ANSWERS))

    publish = outcomes[-1]
    assert publish.ok and publish.error is None
    coverage = (settings.output_dir / "dashboard_publish" / "coverage.md").read_text()
    assert coverage.startswith("# Migrated Power BI report")
    assert "| Overview | v2 | unmapped |" in coverage
    written = json.loads(
        (settings.output_dir / "dashboard_publish" / "dashboard.json").read_text()
    )
    assert written["visual_coverage"]["by_status"] == {"mapped": 1, "unmapped": 1}


def test_a_dry_run_command_ends_after_the_deploy(scaffold: Path) -> None:
    settings = load_settings(scaffold / "kasal.yml", env={})
    dry = {
        **DEPLOY,
        "deployment_results": {
            "sales": {"status": "validated", "view_name": VIEW, "dry_run": True}
        },
    }

    outcomes, events = execute(
        settings, MIGRATION, CrewClient({**ANSWERS, "Metric View Deployer": dry})
    )

    assert [o.name for o in outcomes] == MIGRATION
    assert any("deploy: no dashboard" in event for event in events)
    assert not (settings.output_dir / "deploy" / "deployed_views.json").exists()


def test_a_report_tool_that_answers_with_text_fails_its_step_not_later(
    scaffold: Path,
) -> None:
    settings = real_deploy(scaffold)
    answers = {**ANSWERS, "PBI Report References": "Error: workspace_id is required."}

    outcomes, _ = execute(settings, MIGRATION, CrewClient(answers))

    assert [(o.name, o.status) for o in outcomes][-1] == ("dashboard_report", "FAILED")
    assert "gave no report as JSON" in (outcomes[-1].error or "")
    assert "workspace_id is required" in (outcomes[-1].error or "")
    # The metric views are created all the same.
    assert [o.ok for o in outcomes[:3]] == [True, True, True]


def test_a_step_with_an_approval_gate_is_not_approved_unasked(scaffold: Path) -> None:
    settings = real_deploy(scaffold)
    client = CrewClient(ANSWERS, gate="Databricks Dashboard Creator")

    outcomes, _ = execute(settings, MIGRATION, client)

    assert outcomes[-1].name == "dashboard_publish"
    assert outcomes[-1].status == runner.WAITING_FOR_APPROVAL
    assert "set auto_approve: true" in (outcomes[-1].error or "")
    assert not (settings.output_dir / "dashboard_publish" / "dashboard.json").exists()


def test_the_model_summary_names_each_models_dashboard(scaffold: Path) -> None:
    raw = yaml.safe_load(real_deploy(scaffold).path.read_text())
    raw["models"] = [
        {"name": "sales", "variables": {"dashboard_title": "Sales"}},
        {"name": "finance", "variables": {"dashboard_title": "Finance"}},
    ]
    path = scaffold / "kasal.yml"
    path.write_text(yaml.safe_dump(raw, sort_keys=False))
    settings = load_settings(path, env={}, variables={"warehouse_id": "wh-1"})
    assert not [p for p in validation.validate(settings, MIGRATION) if p.blocking]

    outcomes, _ = execute(settings, MIGRATION, CrewClient(ANSWERS))

    assert [(o.model, o.name, o.error) for o in outcomes if not o.ok] == []
    summary = settings.output_dir / "dashboard_publish" / "summary.md"
    text = summary.read_text()
    assert "Dashboards:" in text
    assert "- sales: Dashboard: 'Migrated Power BI report'" in text
    rows = json.loads(summary.with_suffix(".json").read_text())["rows"]
    assert rows[0]["dashboard"]["path"].endswith(".lvdash.json")


def test_models_that_share_one_dashboard_title_are_warned_about(
    scaffold: Path,
) -> None:
    raw = yaml.safe_load(real_deploy(scaffold).path.read_text())
    raw["models"] = [{"name": "sales"}, {"name": "finance"}]
    path = scaffold / "kasal.yml"
    path.write_text(yaml.safe_dump(raw, sort_keys=False))
    settings = load_settings(path, env={}, variables={"warehouse_id": "wh-1"})

    problems = validation.validate(settings, MIGRATION)

    assert any(
        p.run == "dashboard_publish" and "replaces the dashboard" in p.message
        for p in problems
        if not p.blocking
    )
