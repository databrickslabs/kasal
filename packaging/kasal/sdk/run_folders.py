"""The folders inside a run's folder that hold what a run is in the middle of, or
what a run that did not succeed left.

``<output_dir>/<run>/`` (or ``<output_dir>/<run>/<model>/``) holds the outputs of
the last run that succeeded. Two folders sit beside them, both created and
replaced by this command only (``kasal.sdk.staging``):

- ``.staging/``  what a run writes while it runs, before it is judged;
- ``.failed/``   the files of the latest run that did not succeed: its
                 ``result.json``, ``traces.jsonl`` and any partial files.

Names of runs and models cannot start with a dot (``settings.RUN_NAME``), so
neither can be taken for a run or a model.
"""

import datetime
import json
import re
from pathlib import Path

__all__ = ["FAILED_FOLDER", "STAGING_FOLDER", "stale_note"]

#: Where a run writes while it runs.
STAGING_FOLDER = ".staging"
#: Where a run that did not succeed leaves its files.
FAILED_FOLDER = ".failed"


def _stamp(value: object, fallback: float) -> str:
    """A run's time as ``YYYY-MM-DD HH:MM ZONE`` in local time, from its record or the file's
    time. A record's time without a zone is UTC (the server stores UTC), so it is converted;
    shown as it was, it read an hour or more off the local clock."""
    moment: datetime.datetime | None = None
    if isinstance(value, str) and value:
        try:
            moment = datetime.datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            moment = None
        if moment is not None and moment.tzinfo is None:
            moment = moment.replace(tzinfo=datetime.timezone.utc)
    if moment is None:
        moment = datetime.datetime.fromtimestamp(fallback, tz=datetime.timezone.utc)
    return moment.astimezone().strftime("%Y-%m-%d %H:%M %Z").strip()


#: What the server writes as a finished run's ``error``: says nothing about why it failed.
_GENERIC_ERROR = re.compile(r"^\s*(?:crew|flow)?\s*execution completed\.?\s*$", re.I)


def _first_line(text: str, limit: int = 160) -> str:
    line = text.strip().splitlines()[0] if text.strip() else ""
    return line if len(line) <= limit else line[: limit - 1] + "…"


def stale_note(folder: Path, label: str) -> str | None:
    """What a reader is told when the folder's outputs are older than a failed run.

    The outputs are those of the last successful run; ``<folder>/.failed/`` holds
    a later run that did not succeed. Returns the warning, or ``None`` when there
    is no failed run, no output, or the failed run is not newer than the output.
    Read only: nothing is changed, and nothing is raised.
    """
    failed = folder / FAILED_FOLDER / "result.json"
    good = folder / "result.json"
    try:
        failed_mtime = failed.stat().st_mtime
        good_mtime = good.stat().st_mtime
    except OSError:
        return None
    if failed_mtime <= good_mtime:
        return None
    try:
        failed_record = json.loads(failed.read_text(encoding="utf-8"))
        good_record = json.loads(good.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        failed_record, good_record = {}, {}
    if not isinstance(failed_record, dict):
        failed_record = {}
    if not isinstance(good_record, dict):
        good_record = {}
    # The tool's own error first: the run's error of a crew that ran to its end is the
    # generic "Crew execution completed", which hid the reason.
    errors: list[str] = []
    tool_errors = failed_record.get("tool_errors")
    if isinstance(tool_errors, list):
        errors += [str(error) for error in tool_errors]
    errors.append(str(failed_record.get("error") or ""))
    reason = next(
        (
            _first_line(error)
            for error in errors
            if error.strip() and not _GENERIC_ERROR.match(error)
        ),
        "",
    )
    failed_at = _stamp(
        failed_record.get("completed_at") or failed_record.get("created_at"),
        failed_mtime,
    )
    good_at = _stamp(
        good_record.get("completed_at") or good_record.get("created_at"), good_mtime
    )
    cause = f" ({reason})" if reason else ""
    return (
        f"{label}: the last run failed at {failed_at}{cause}; using the outputs "
        f"of {good_at} — run it again to replace them"
    )
