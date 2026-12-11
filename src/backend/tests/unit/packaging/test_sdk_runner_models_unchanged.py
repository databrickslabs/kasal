"""A model list: what the summary says about a model this command did not run.

Both cases were found against a real server on 2026-12-07 and not by the fakes:

- a command that is refused (no ``--replace``) started nothing and left every
  model's folder as it was, but replaced the summary with five ``REFUSED``
  rows, so the next ``--resume`` ran every model again;
- a command that is interrupted has removed the files the last command wrote
  for the models in flight, but left their rows saying ``COMPLETED``.
"""

import asyncio
from pathlib import Path
from typing import Any

import pytest

from kasal.sdk import runner

from .test_sdk_runner import execute
from .test_sdk_runner_models import BulkClient, project, rows_of, summary_of

SERVER = "https://example.com"


def summary_files(settings: Any, run: str) -> tuple[str, str]:
    folder = settings.output_dir / run
    return (
        (folder / "summary.json").read_text(encoding="utf-8"),
        (folder / "summary.md").read_text(encoding="utf-8"),
    )


def test_a_refused_command_leaves_the_summary_as_it_was(tmp_path: Path) -> None:
    settings = project(tmp_path, ["a", "b", "c"], server=SERVER)
    execute(settings, ["config"], BulkClient({"Config crew [b]": "FAILED"}))
    before = summary_files(settings, "config")

    # The same command again: the crews are saved there now, and no --replace.
    again = BulkClient()
    again.existing = [f"Config crew [{model}]" for model in "abc"]
    outcomes, _events = execute(settings, ["config"], again)

    # The command still says what it did: nothing, and why.
    assert [o.status for o in outcomes] == [runner.REFUSED] * 3
    assert again.calls == [], "nothing was written to the server"
    assert summary_files(settings, "config") == before
    rows = rows_of(settings, "config")
    assert [rows[m]["status"] for m in "abc"] == ["COMPLETED", "FAILED", "COMPLETED"]

    # So --resume still knows what succeeded: only the failed model runs.
    resumed = BulkClient()
    execute(settings, ["config"], resumed, resume=True, replace=True)
    assert resumed.imported_names() == ["Config crew [b]"]


def test_a_refused_model_beside_others_keeps_its_last_row(tmp_path: Path) -> None:
    settings = project(tmp_path, ["a", "b"], server=SERVER)
    execute(settings, ["config"], BulkClient())
    row_of_a = rows_of(settings, "config")["a"]

    # b finishes first and the summary is rewritten; a's row must not be lost.
    second = BulkClient({"Config crew [b]": "FAILED"})
    second.existing = ["Config crew [a]"]
    settings_b_first = project(tmp_path, ["b", "a"], server=SERVER)
    outcomes, _events = execute(settings_b_first, ["config"], second)

    assert [(o.model, o.status) for o in outcomes] == [
        ("b", "FAILED"),
        ("a", runner.REFUSED),
    ]
    rows = rows_of(settings, "config")
    assert rows["a"] == row_of_a
    assert rows["b"]["status"] == "FAILED"
    summary = summary_of(settings, "config")
    assert (summary["succeeded"], summary["failed"]) == (1, 1)


def test_a_refused_model_without_an_earlier_row_is_recorded_as_refused(
    tmp_path: Path,
) -> None:
    settings = project(tmp_path, ["a", "b"], server=SERVER)
    client = BulkClient()
    client.existing = ["Config crew [a]"]

    execute(settings, ["config"], client)

    rows = rows_of(settings, "config")
    assert rows["a"]["status"] == runner.REFUSED
    assert "--replace" in rows["a"]["error"]
    assert rows["b"]["status"] == "COMPLETED"


def test_an_interrupted_model_no_longer_has_the_row_of_its_last_run(
    tmp_path: Path,
) -> None:
    settings = project(tmp_path, ["a", "b"])
    execute(settings, ["config"], BulkClient())
    assert rows_of(settings, "config")["a"]["status"] == "COMPLETED"

    interrupted = BulkClient()
    interrupted.raise_on_wait = asyncio.CancelledError()
    with pytest.raises(asyncio.CancelledError):
        execute(settings, ["config"], interrupted)

    # a was started, so the files of its last run are gone, and it was stopped.
    assert ("stop", "exec-1") in interrupted.calls
    assert not (settings.output_dir / "config" / "a" / "result.json").exists()
    summary = summary_of(settings, "config")
    row = summary["rows"][0]
    assert (row["model"], row["status"], row["ok"]) == ("a", "STOPPED", False)
    assert row["execution_id"] == "exec-1"
    assert "interrupted" in row["error"]
    # b was never started: it is listed as not run, not as succeeded.
    assert summary["not_run"] == ["b"]
    assert summary["succeeded"] == 0


def test_an_interrupted_run_whose_stop_did_not_get_through_says_so(
    tmp_path: Path,
) -> None:
    settings = project(tmp_path, ["a"])
    client = BulkClient()
    client.raise_on_wait = asyncio.CancelledError()

    async def unreachable(_execution_id: str) -> dict[str, Any]:
        raise OSError("connection refused")

    client.stop = unreachable  # type: ignore[method-assign]
    with pytest.raises(asyncio.CancelledError):
        execute(settings, ["config"], client)

    row = rows_of(settings, "config")["a"]
    assert row["status"] == runner.ERROR
    assert "may still be running" in row["error"]
