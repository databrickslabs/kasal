"""A run's outputs replace the last good ones only when the run succeeded.

A run that did not succeed (a tool error, a FAILED status, a degraded read) keeps
the outputs of the last successful run in ``<folder>`` and leaves its own files
under ``<folder>/.failed/``. The next run reads the same files as before, so a
downstream ``${output:...}`` keeps working until a run succeeds again.
"""

import json
from pathlib import Path
from typing import Any

import pytest

from kasal.sdk.secrets import ResolutionError
from kasal.sdk.validation import validate

from .test_sdk_runner import FakeClient, config_row, execute, resolver_for, two_runs
from .test_sdk_runner_models import BulkClient, project, rows_of

__all__ = ["two_runs"]

TOOL_ERROR = "warehouse_id is required for a live deploy"


def _read(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def _yesterday(settings: Any) -> None:
    """The last successful config run: its pipeline_config.json says yesterday."""
    client = FakeClient()
    client.history_rows["exec-1"] = [config_row({"from": "yesterday"})]
    outcomes, _ = execute(settings, ["config"], client)
    assert outcomes[0].ok


def test_a_successful_run_replaces_the_outputs_of_the_last_one(two_runs: Any) -> None:
    _yesterday(two_runs)
    today = FakeClient()
    today.history_rows["exec-1"] = [config_row({"from": "today"})]

    outcomes, _ = execute(two_runs, ["config"], today)

    folder = two_runs.output_dir / "config"
    assert outcomes[0].ok
    assert _read(folder / "pipeline_config.json") == {"from": "today"}
    assert not (folder / ".staging").exists()
    assert not (folder / ".failed").exists()
    assert outcomes[0].files
    assert all(folder in path.parents for path in outcomes[0].files)


@pytest.mark.parametrize("how", ["tool_error", "server_status"])
def test_a_run_that_did_not_succeed_keeps_the_last_good_outputs(
    two_runs: Any, how: str
) -> None:
    _yesterday(two_runs)
    folder = two_runs.output_dir / "config"
    broken = FakeClient({"Config crew": "FAILED"} if how == "server_status" else None)
    broken.history_rows["exec-1"] = [config_row({"from": "today"})]
    if how == "tool_error":
        broken.results["exec-1"] = {"error": TOOL_ERROR}

    outcomes, events = execute(two_runs, ["config"], broken)

    assert (outcomes[0].status, outcomes[0].ok) == ("FAILED", False)
    # The last good outputs are exactly as they were.
    assert _read(folder / "pipeline_config.json") == {"from": "yesterday"}
    assert _read(folder / "result.json")["status"] == "COMPLETED"
    assert json.loads(
        resolver_for(two_runs).resolve("${output:config/pipeline_config.json}")
    ) == {"from": "yesterday"}
    # The failed run's own record and files are apart, and say where they are.
    failed = folder / ".failed"
    # The server's own status: COMPLETED when only a tool reported the error.
    server_status = "COMPLETED" if how == "tool_error" else "FAILED"
    assert _read(failed / "result.json")["status"] == server_status
    assert _read(failed / "pipeline_config.json") == {"from": "today"}
    assert (failed / "traces.jsonl").is_file()
    assert {"result.json", "traces.jsonl"} <= {p.name for p in outcomes[0].files}
    assert all(failed in path.parents for path in outcomes[0].files)
    assert any(f"this run's files are in {failed}" in event for event in events)
    assert not (folder / ".staging").exists()
    if how == "tool_error":
        assert any(
            TOOL_ERROR in error
            for error in _read(failed / "result.json")["tool_errors"]
        )


def test_a_first_run_that_fails_leaves_nothing_for_the_next_run_to_read(
    two_runs: Any,
) -> None:
    client = FakeClient({"Config crew": "FAILED"})
    client.history_rows["exec-1"] = [config_row({"from": "today"})]

    outcomes, _ = execute(two_runs, ["config"], client)

    folder = two_runs.output_dir / "config"
    assert outcomes[0].status == "FAILED"
    assert not (folder / "pipeline_config.json").exists()
    assert _read(folder / ".failed" / "pipeline_config.json") == {"from": "today"}
    with pytest.raises(ResolutionError, match="pipeline_config.json"):
        resolver_for(two_runs).resolve("${output:config/pipeline_config.json}")


def test_a_failed_model_keeps_its_own_outputs_and_resume_runs_only_it(
    tmp_path: Path,
) -> None:
    settings = project(tmp_path, ["a", "b"])
    execute(settings, ["config"], BulkClient())
    a_folder = settings.output_dir / "config" / "a"
    good = (a_folder / "pipeline_config.json").read_text(encoding="utf-8")

    failing = BulkClient({"Config crew [a]": "FAILED"})
    outcomes, _ = execute(settings, ["config"], failing)

    assert [(o.model, o.status) for o in outcomes] == [
        ("a", "FAILED"),
        ("b", "COMPLETED"),
    ]
    assert (a_folder / "pipeline_config.json").read_text(encoding="utf-8") == good
    assert _read(a_folder / "result.json")["status"] == "COMPLETED"
    assert _read(a_folder / ".failed" / "result.json")["status"] == "FAILED"
    assert rows_of(settings, "config")["a"]["status"] == "FAILED"
    # The model that succeeded holds no failed folder.
    assert not (settings.output_dir / "config" / "b" / ".failed").exists()

    again = BulkClient()
    execute(settings, ["config"], again, resume=True)

    assert again.imported_names() == ["Config crew [a]"]
    assert rows_of(settings, "config")["a"]["status"] == "COMPLETED"
    assert not (a_folder / ".failed").exists()
    assert not (a_folder / ".staging").exists()


# ------------------------------------------------ warning about older outputs

MSOLAP = "DatasetExecuteQueriesError: Failed to open the MSOLAP connection"


def _failing_config() -> FakeClient:
    broken = FakeClient({"Config crew": "FAILED"})
    broken.record_error = MSOLAP
    broken.history_rows["exec-1"] = [config_row({"from": "today"})]
    return broken


def test_a_run_reading_outputs_older_than_a_failed_run_is_warned(two_runs: Any) -> None:
    _yesterday(two_runs)
    execute(two_runs, ["config"], _failing_config())

    outcomes, events = execute(two_runs, ["generate"], FakeClient())

    assert outcomes[0].ok
    notes = [event for event in events if "the last run failed" in event]
    assert len(notes) == 1
    assert notes[0].startswith("warning: config: the last run failed at ")
    assert f"({MSOLAP})" in notes[0]
    assert "using the outputs of " in notes[0]


def test_validate_shows_the_warning_without_blocking(two_runs: Any) -> None:
    _yesterday(two_runs)
    execute(two_runs, ["config"], _failing_config())

    problems = validate(two_runs, ["generate"])

    notes = [p for p in problems if "the last run failed" in str(p)]
    assert len(notes) == 1
    assert not notes[0].blocking
    assert [p for p in problems if p.blocking] == []


def test_a_later_success_removes_the_warning(two_runs: Any) -> None:
    _yesterday(two_runs)
    execute(two_runs, ["config"], _failing_config())
    healed = FakeClient()
    healed.history_rows["exec-1"] = [config_row({"from": "fixed"})]
    execute(two_runs, ["config"], healed)

    outcomes, events = execute(two_runs, ["generate"], FakeClient())

    assert outcomes[0].ok
    assert not [event for event in events if "the last run failed" in event]
    assert not (two_runs.output_dir / "config" / ".failed").exists()


def test_a_model_list_warns_for_the_model_whose_run_failed(tmp_path: Path) -> None:
    settings = project(tmp_path, ["a", "b"])
    execute(settings, ["config", "generate"], BulkClient())
    failing = BulkClient({"Config crew [a]": "FAILED"})
    failing.record_error = MSOLAP
    execute(settings, ["config"], failing)

    outcomes, events = execute(settings, ["generate"], BulkClient())

    assert all(o.ok for o in outcomes)
    notes = [event for event in events if "the last run failed" in event]
    assert len(notes) == 1
    assert notes[0].startswith("warning: config [a]: the last run failed at ")
