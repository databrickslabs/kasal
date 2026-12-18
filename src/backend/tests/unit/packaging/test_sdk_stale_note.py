"""The warning about outputs older than a failed run: its times, its reason, who gets it.

Seen in a live run: ``config: the last run failed at 2026-12-15 13:08 (Crew execution
completed); using the outputs of 2026-12-15 10:58``. The times were the server's UTC shown as
local time (an hour off in CET) with no zone, the reason was the generic text of a crew that ran
to its end instead of the tool's error, and only the first run of the command that read the
folder was warned (``benchmark`` after ``generate`` read the same config and was told nothing).
"""

import datetime
import json
import os
import time
from pathlib import Path
from typing import Any

import pytest

from kasal.sdk.run_folders import FAILED_FOLDER, _stamp, stale_note

from .test_sdk_runner import FakeClient, config_row, execute, resolver_for, two_runs

__all__ = ["two_runs"]


@pytest.fixture
def central_european(monkeypatch: pytest.MonkeyPatch):
    if not hasattr(time, "tzset"):
        pytest.skip("time.tzset is not available on this platform")
    monkeypatch.setenv("TZ", "Europe/Vienna")
    time.tzset()
    yield
    monkeypatch.delenv("TZ", raising=False)
    time.tzset()


def test_a_record_time_without_zone_is_utc_shown_in_local_time(central_european):
    assert _stamp("2026-12-15T12:08:30.5", 0.0) == "2026-12-15 13:08 CET"
    assert _stamp("2026-12-15T12:08:30+00:00", 0.0) == "2026-12-15 13:08 CET"


def test_a_file_time_is_shown_in_local_time_with_its_zone(central_european):
    moment = datetime.datetime(2026, 12, 15, 9, 58, tzinfo=datetime.timezone.utc)
    assert _stamp(None, moment.timestamp()) == "2026-12-15 10:58 CET"


def _folder(tmp_path: Path, failed: dict[str, Any]) -> Path:
    folder = tmp_path / "deploy"
    (folder / FAILED_FOLDER).mkdir(parents=True)
    good = folder / "result.json"
    good.write_text(json.dumps({"completed_at": "2026-12-15T09:58:00"}))
    bad = folder / FAILED_FOLDER / "result.json"
    bad.write_text(json.dumps(failed))
    os.utime(good, (1_000, 1_000))
    return folder


def test_the_reason_is_the_tool_error_not_the_generic_completion(tmp_path: Path):
    folder = _folder(
        tmp_path,
        {
            "status": "COMPLETED",
            "error": "Crew execution completed",
            "tool_errors": ["C_Dim_Function: [UNRESOLVED_COLUMN] source.fte"],
            "completed_at": "2026-12-15T13:02:07",
        },
    )
    note = stale_note(folder, "deploy")
    assert note is not None
    assert "(C_Dim_Function: [UNRESOLVED_COLUMN] source.fte)" in note
    assert "Crew execution completed" not in note


def test_a_generic_error_alone_gives_no_reason_in_brackets(tmp_path: Path):
    folder = _folder(tmp_path, {"error": "Crew execution completed"})
    note = stale_note(folder, "deploy")
    assert note is not None and "(" not in note.split(";")[0]


def test_the_run_s_own_error_is_kept_when_no_tool_failed(tmp_path: Path):
    folder = _folder(tmp_path, {"error": "Execution timed out after 1800.0 seconds"})
    assert "(Execution timed out after 1800.0 seconds)" in str(stale_note(folder, "x"))


def test_every_run_that_reads_the_stale_folder_is_warned(two_runs: Any) -> None:
    good = FakeClient()
    good.history_rows["exec-1"] = [config_row({"from": "yesterday"})]
    execute(two_runs, ["config"], good)
    broken = FakeClient({"Config crew": "FAILED"})
    broken.history_rows["exec-1"] = [config_row({"from": "today"})]
    execute(two_runs, ["config"], broken)

    resolver = resolver_for(two_runs)
    reference = "${output:config/pipeline_config.json}"
    resolver.resolve(reference)
    resolver.resolve(reference)  # the same run reads the folder twice: one note
    first = resolver.take_stale_notes()
    resolver.resolve(reference)  # the next run reads it too: told again
    second = resolver.take_stale_notes()
    assert len(first) == 1 and len(second) == 1
    assert first[0].startswith("config: the last run failed at ")
