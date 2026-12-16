"""The dashboard of a deploy that created only part of the metric views.

A deploy with `dashboard: true` that creates some views and fails on others is
still FAILED (the command exits 1), but the dashboard steps run, built from the
views it did create; the deploy folder keeps its last good outputs. A deploy
that created no view, timed out, or was a dry run builds no dashboard.
"""

import json
from pathlib import Path
from typing import Any

import pytest
import yaml
from kasal import cli
from kasal.sdk.dashboard_chain import DASHBOARD_STEPS
from kasal.sdk.dashboard_files import views_not_deployed
from kasal.sdk.outcomes import DashboardInfo, RunOutcome
from kasal.sdk.partial_deploy import read_partial
from kasal.sdk.settings import load_settings

from tests.unit.packaging.test_sdk_dashboard_chain import (
    ANSWERS,
    DEPLOY,
    MIGRATION,
    VIEW,
    YAML,
    CrewClient,
    code_of,
    real_deploy,
)
from tests.unit.packaging.test_sdk_runner import execute

DEPLOYER = "Metric View Deployer"
MAPPER = "PBI Visual-UCMV Mapper"
BROKEN = "[UNRESOLVED_COLUMN] A column `no_such_column` cannot be resolved"
PARTIAL = {
    "deployment_results": {
        "sales": {"status": "deployed", "view_name": VIEW},
        "returns": {
            "status": "error",
            "view_name": "main.example_schema.returns",
            "message": BROKEN,
        },
        "empty": {"status": "skipped", "message": "empty definition"},
    },
    "summary": {"deployed": 1, "failed": 1, "skipped": 1},
    "yaml": {"sales": YAML, "returns": YAML, "empty": ""},
}
NONE_DEPLOYED = {
    **PARTIAL,
    "deployment_results": {
        "returns": {"status": "error", "view_name": "x.y.returns", "message": BROKEN}
    },
}


@pytest.fixture
def scaffold(tmp_path: Path) -> Path:
    assert code_of(["init", str(tmp_path / "project")]) == 0
    return tmp_path / "project"


def failed_deploy(answer: dict[str, Any]) -> CrewClient:
    return CrewClient({**ANSWERS, DEPLOYER: answer})


class TimingOutClient(CrewClient):
    """The deployer's run does not finish within its limit."""

    async def wait(self, execution_id: str, **options: Any) -> dict[str, Any]:
        if self.started[execution_id] == DEPLOYER:
            raise TimeoutError("the server stopped it")
        return await super().wait(execution_id, **options)


def statuses(outcomes: list[RunOutcome]) -> list[tuple[str, str]]:
    return [(outcome.name, outcome.status) for outcome in outcomes]


# ------------------------------------------------------------- partial deploy


def test_a_partial_deploy_fails_and_still_builds_the_dashboard_from_its_views(
    scaffold: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    settings = real_deploy(scaffold)
    client = failed_deploy(PARTIAL)

    outcomes, events = execute(settings, MIGRATION, client)

    assert statuses(outcomes) == [
        ("config", "COMPLETED"),
        ("generate", "COMPLETED"),
        ("deploy", "FAILED"),
        *((step, "COMPLETED") for step in DASHBOARD_STEPS),
    ]
    assert BROKEN in (outcomes[2].error or "")
    out = settings.output_dir
    failed = out / "deploy" / ".failed" / "deployed_views.json"
    # The failed deploy is not promoted: the deploy folder has no outputs of it.
    assert not (out / "deploy" / "deployed_views.json").exists()
    subset = json.loads(failed.read_text())
    assert subset["deployment_results"] == {
        "sales": {"status": "deployed", "view_name": VIEW}
    }
    # The mapper is given exactly the views the failed deploy created.
    mapper = client.overlay(MAPPER, MAPPER)
    assert mapper["ucmv_output"] == failed.read_text()
    # No "the last run failed; using the outputs of ..." warning: the subset is wanted.
    assert not any("the last run failed" in event for event in events)
    note = next(e for e in events if "metric view(s) deployed" in e)
    assert note.startswith("deploy: 1 of 3 metric view(s) deployed")
    assert "returns (" + BROKEN in note and "empty (skipped — empty definition)" in note

    # The coverage report and the dashboard line name what is missing.
    coverage = (out / "dashboard_publish" / "coverage.md").read_text()
    assert "| Overview | v2 | unmapped |" in coverage
    assert "## Metric views not deployed" in coverage
    assert "created 1 of 3 metric view(s)" in coverage
    assert "| returns | [UNRESOLVED_COLUMN]" in coverage
    made = outcomes[-1].dashboard
    assert made is not None and made.views_deployed == 1
    assert [view for view, _ in made.views_not_deployed] == ["returns", "empty"]
    assert outcomes[-1].as_dict()["dashboard"]["views_not_deployed"][0] == {
        "view": "returns",
        "reason": BROKEN,
    }

    # The command still fails (exit 1) and its report names the missing views.
    assert not cli._report_runs(
        settings, [*MIGRATION, *DASHBOARD_STEPS], outcomes, False
    )
    printed = capsys.readouterr().out
    assert "deploy           FAILED" in printed
    line = next(text for text in printed.splitlines() if text.startswith("Dashboard:"))
    assert "built from 1 of 3 metric view(s), not deployed: returns (" in line


def test_a_partial_deploy_keeps_the_last_good_deploy_outputs(scaffold: Path) -> None:
    settings = real_deploy(scaffold)
    execute(settings, MIGRATION, CrewClient(ANSWERS))
    good = settings.output_dir / "deploy" / "deployed_views.json"
    before = good.read_text()

    outcomes, events = execute(settings, MIGRATION, failed_deploy(PARTIAL))

    assert outcomes[2].status == "FAILED" and outcomes[-1].ok
    assert good.read_text() == before
    # The next command reading the deploy is warned as before.
    assert (
        settings.output_dir / "deploy" / ".failed" / "deployed_views.json"
    ).is_file()


def test_runs_named_after_the_dashboard_steps_are_not_started(scaffold: Path) -> None:
    settings = real_deploy(scaffold)

    outcomes, events = execute(
        settings, [*MIGRATION, "benchmark_check"], failed_deploy(PARTIAL)
    )

    assert [o.name for o in outcomes] == [*MIGRATION, *DASHBOARD_STEPS]
    assert "deploy: did not succeed; skipping benchmark_check" in events


def test_a_dashboard_step_that_fails_stops_the_rest(scaffold: Path) -> None:
    settings = real_deploy(scaffold)
    client = CrewClient(
        {**ANSWERS, DEPLOYER: PARTIAL, "PBI Visual-UCMV Mapper": {"error": "no view"}}
    )

    outcomes, events = execute(settings, MIGRATION, client)

    assert statuses(outcomes)[2:] == [
        ("deploy", "FAILED"),
        ("dashboard_report", "COMPLETED"),
        ("dashboard_mapping", "FAILED"),
    ]
    assert "dashboard_mapping: did not succeed; skipping dashboard_publish" in events


def test_a_model_list_builds_each_models_dashboard_from_its_own_views(
    scaffold: Path,
) -> None:
    raw = yaml.safe_load(real_deploy(scaffold).path.read_text())
    raw["models"] = [
        {"name": "sales", "variables": {"dashboard_title": "Sales"}},
        {"name": "finance", "variables": {"dashboard_title": "Finance"}},
    ]
    path = scaffold / "kasal.yml"
    path.write_text(yaml.safe_dump(raw, sort_keys=False))
    settings = load_settings(path, env={}, variables={"warehouse_id": "wh-1"})
    client = failed_deploy(PARTIAL)

    outcomes, _ = execute(settings, MIGRATION, client)

    for model in ("sales", "finance"):
        assert [(o.name, o.status) for o in outcomes if o.model == model] == [
            ("config", "COMPLETED"),
            ("generate", "COMPLETED"),
            ("deploy", "FAILED"),
            *((step, "COMPLETED") for step in DASHBOARD_STEPS),
        ]
        failed = settings.output_dir / "deploy" / model / ".failed"
        mapper = client.overlay(f"{MAPPER} [{model}]", MAPPER)
        assert mapper["ucmv_output"] == (failed / "deployed_views.json").read_text()
    text = (settings.output_dir / "dashboard_publish" / "summary.md").read_text()
    assert "built from 1 of 3 metric view(s)" in text


# ------------------------------------------------------------ no dashboard


def test_a_deploy_that_created_no_view_builds_no_dashboard(scaffold: Path) -> None:
    settings = real_deploy(scaffold)

    outcomes, events = execute(settings, MIGRATION, failed_deploy(NONE_DEPLOYED))

    assert statuses(outcomes)[-1] == ("deploy", "FAILED")
    assert (
        "deploy: no dashboard — no metric view was deployed, so there is nothing to "
        "draw it from"
    ) in events
    assert (
        "deploy: did not succeed; skipping dashboard_report, dashboard_mapping, "
        "dashboard_publish"
    ) in events
    assert not (
        settings.output_dir / "deploy" / ".failed" / "deployed_views.json"
    ).exists()


def test_a_deploy_that_timed_out_with_no_answer_builds_no_dashboard(
    scaffold: Path,
) -> None:
    settings = real_deploy(scaffold)
    answers = {name: answer for name, answer in ANSWERS.items() if name != DEPLOYER}

    outcomes, events = execute(settings, MIGRATION, TimingOutClient(answers))

    assert statuses(outcomes)[-1] == ("deploy", "TIMED_OUT")
    assert any(
        e.startswith("deploy: no dashboard — the deploy timed out") for e in events
    )
    assert any("skipping dashboard_report" in e for e in events)


def test_a_deploy_that_timed_out_after_its_tool_answered_uses_that_answer(
    scaffold: Path,
) -> None:
    """The deployer finished and named the views it created; the agent did not."""
    settings = real_deploy(scaffold)

    outcomes, events = execute(
        settings, MIGRATION, TimingOutClient({**ANSWERS, DEPLOYER: PARTIAL})
    )

    assert statuses(outcomes)[2:] == [
        ("deploy", "TIMED_OUT"),
        *((step, "COMPLETED") for step in DASHBOARD_STEPS),
    ]
    assert any(e.startswith("deploy: 1 of 3 metric view(s) deployed") for e in events)


def test_a_dry_run_that_fails_builds_no_dashboard(scaffold: Path) -> None:
    settings = load_settings(scaffold / "kasal.yml", env={})
    dry = {
        **DEPLOY,
        "deployment_results": {
            "sales": {"status": "error", "view_name": VIEW, "message": BROKEN}
        },
    }

    outcomes, events = execute(settings, MIGRATION, failed_deploy(dry))

    assert [o.name for o in outcomes] == MIGRATION
    assert outcomes[-1].status == "FAILED"
    assert any("deploy: no dashboard — the deploy is a dry run" in e for e in events)
    assert not any("metric view(s) deployed" in e for e in events)


# ------------------------------------------------------------------ pieces


def test_views_not_deployed_names_each_view_and_its_reason() -> None:
    assert views_not_deployed(PARTIAL) == [
        ("returns", BROKEN),
        ("empty", "skipped — empty definition"),
    ]
    grants = {
        "deployment_results": {
            "sales": {"status": "deployed_grants_incomplete", "view_name": VIEW}
        },
        "yaml": {"sales": YAML},
    }
    assert views_not_deployed(grants) == []


def test_read_partial_needs_the_failed_runs_list_of_views(tmp_path: Path) -> None:
    failed = tmp_path / "deploy" / ".failed"
    failed.mkdir(parents=True)
    subset = failed / "deployed_views.json"
    subset.write_text(json.dumps({"deployment_results": {}, "yaml": {}}))

    empty = RunOutcome("deploy", "e-1", "FAILED", "x", (subset,))
    assert "no metric view was deployed" in str(read_partial(empty))
    nothing = RunOutcome("deploy", "e-1", "ERROR", "x", ())
    assert "ended ERROR without a list" in str(read_partial(nothing))

    subset.write_text(json.dumps({"deployment_results": {"sales": {}}, "yaml": {}}))
    (failed / "result.json").write_text(json.dumps({"result": json.dumps(PARTIAL)}))
    found = read_partial(RunOutcome("deploy", "e-1", "FAILED", "x", (subset,)))
    assert not isinstance(found, str)
    assert found.deployed == ("sales",) and found.total == 3
    assert found.missing[0] == ("returns", BROKEN)


def test_the_dashboard_line_is_unchanged_without_missing_views() -> None:
    made = DashboardInfo(display_name="D", path="", url="")
    assert made.line() == "Dashboard: 'D'"
    assert "views_not_deployed" not in made.as_dict()
