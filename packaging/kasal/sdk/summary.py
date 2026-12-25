"""The summary of a model list: one row per model, written as the models finish.

For every run of the command, ``<output_dir>/<run>/`` gets::

    summary.json      the rows as data, and how many models succeeded
    summary.md        the same as a table to read

A row is one model's outcome of that run: status, the numbers its tools
reported (``kasal.sdk.outcomes`` says which field each comes from; a number
the run did not report is ``null``), how long it took, and the error. A row
whose tools flagged something also has ``warnings`` and, when a tool read the
model only in part, ``degraded`` (``kasal.sdk.tool_flags``); the table lists
the warnings below it. A row of a run that created a dashboard has
``dashboard`` (name, path, link, coverage), listed below the table too. The
files are rewritten after each model, so a command that is interrupted leaves
the rows of the models that finished, and ``--resume`` can pick up from them.

**A refused run changes nothing, its row included.** A run with the status
``REFUSED`` started nothing and left the model's folder as the last command
wrote it, so the row the last summary has for that model is kept as it is. A
command that is refused as a whole (no ``--replace``) therefore leaves the
summary saying what it said, and ``--resume`` still finds what succeeded.

**Resume.** A model's run is skipped when the summary of the last command
says it succeeded and its ``result.json`` is still in its folder. Its row is
carried over, marked ``resumed``. Nothing else of the old summary is used.

**Credentials.** A row holds names, statuses, numbers and the run's error,
which the runner has already scrubbed; the text is scrubbed once more with
the command's credentials before it is written. A model's variables are never
written: they are where a credential would be.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
from pathlib import Path
from typing import Any, Callable, Collection, Mapping, Sequence

from kasal.sdk.artifacts import OutputError, scrub, write_private_file
from kasal.sdk.outcomes import (
    COMPLETED,
    METRIC_FIELDS,
    REFUSED,
    RunMetrics,
    RunOutcome,
)

__all__ = ["SUMMARY_JSON", "SUMMARY_MD", "Summary", "table"]

SUMMARY_JSON = "summary.json"
SUMMARY_MD = "summary.md"

_COLUMNS = (
    ("Translated", "measures_translated"),
    ("Untranslated", "measures_untranslated"),
    ("Approximated", "measures_approximated"),
    ("Compared", "measures_compared"),
    ("Match %", "matching_share"),
    ("Views deployed", "metric_views_deployed"),
)
_MAX_ERROR = 100


def _shown(value: Any) -> str:
    return "-" if value is None else str(value)


def _time(seconds: float | None) -> str:
    return "-" if seconds is None else f"{seconds:.0f} s"


def _flagged(outcome: RunOutcome) -> dict[str, Any]:
    """``warnings`` and ``degraded`` of a row, each only when there is one."""
    flagged: dict[str, Any] = {}
    if outcome.warnings:
        flagged["warnings"] = list(outcome.warnings)
    if outcome.degraded:
        flagged["degraded"] = list(outcome.degraded)
    return flagged


def _texts(value: Any) -> tuple[str, ...]:
    """The texts of a list in a summary someone may have edited."""
    if not isinstance(value, list):
        return ()
    return tuple(item for item in value if isinstance(item, str) and item)


def _row(outcome: RunOutcome) -> dict[str, Any]:
    return {
        "model": outcome.model,
        "status": outcome.status,
        "ok": outcome.ok,
        "execution_id": outcome.execution_id,
        **(outcome.metrics or RunMetrics()).as_dict(),
        "seconds": outcome.seconds,
        "error": outcome.error,
        "folder": outcome.model,
        "resumed": outcome.resumed,
        **_flagged(outcome),
        **(
            {"dashboard": outcome.dashboard.as_dict()}
            if outcome.dashboard is not None
            else {}
        ),
    }


def _number(value: Any, kind: type) -> Any:
    """A number of a summary someone may have edited: as stated, or nothing."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return kind(value) if value >= 0 else None


def _earlier_row(run: str, row: Mapping[str, Any]) -> RunOutcome:
    """A row of an earlier summary as it stands, whatever its status."""
    error = row.get("error")
    return dataclasses.replace(
        _carried(run, row),
        status=str(row.get("status") or ""),
        error=error if isinstance(error, str) else None,
        resumed=row.get("resumed") is True,
        degraded=_texts(row.get("degraded")),
    )


def _read_rows(path: Path) -> list[Mapping[str, Any]]:
    """The rows of a summary file; none when it cannot be read as one."""
    try:
        loaded = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return []
    rows = loaded.get("rows") if isinstance(loaded, dict) else None
    return (
        [row for row in rows if isinstance(row, dict)] if isinstance(rows, list) else []
    )


def _carried(run: str, row: Mapping[str, Any]) -> RunOutcome:
    """A successful row of an earlier summary as this command's outcome."""
    metrics = RunMetrics(
        **{
            name: _number(row.get(name), float if name == "matching_share" else int)
            for name in METRIC_FIELDS
        }
    )
    return RunOutcome(
        name=run,
        execution_id=str(row.get("execution_id") or ""),
        status=COMPLETED,
        error=None,
        files=(),
        model=str(row.get("model")),
        seconds=_number(row.get("seconds"), float),
        metrics=metrics,
        resumed=True,
        warnings=_texts(row.get("warnings")),
    )


def _markdown(run: str, models: Sequence[str], rows: Sequence[RunOutcome]) -> str:
    done = sum(1 for row in rows if row.ok)
    lines = [
        f"# {run}: {done} of {len(models)} models succeeded",
        "",
        "| Model | Status | "
        + " | ".join(title for title, _ in _COLUMNS)
        + " | Time | Error |",
        "|---|---|" + "---:|" * (len(_COLUMNS) + 1) + "---|",
    ]
    for row in rows:
        metrics = (row.metrics or RunMetrics()).as_dict()
        error = " ".join((row.error or "").split()).replace("|", "\\|")
        status = row.status + (" (resumed)" if row.resumed else "")
        cells = [row.model, status]
        cells += [_shown(metrics[name]) for _, name in _COLUMNS]
        cells += [_time(row.seconds), error]
        lines.append("| " + " | ".join(cells) + " |")
    for row in rows:
        if row.warnings:
            lines += ["", f"Warnings of {row.model}:"]
            lines += [f"- {' '.join(text.split())}" for text in row.warnings]
    dashboards = [
        f"- {row.model}: {made.line()}"
        for row in rows
        if (made := row.dashboard) is not None
    ]
    if dashboards:
        lines += ["", "Dashboards:", *dashboards]
    pending = [model for model in models if model not in {row.model for row in rows}]
    if pending:
        lines += ["", f"Not run: {', '.join(pending)}"]
    lines += [
        "",
        "A dash is a number the run did not report. Each model's files are in "
        "the folder of its name beside this file.",
    ]
    return "\n".join(lines)


class Summary:
    """The rows of one command's model list, per run, and their files."""

    def __init__(
        self,
        output_dir: Path,
        runs: Sequence[str],
        models: Sequence[str],
        *,
        secrets: Callable[[], Collection[str]] = tuple,
    ) -> None:
        self._output_dir = Path(output_dir)
        self._models = list(models)
        self._rows: dict[str, dict[str, RunOutcome]] = {run: {} for run in runs}
        # What the last command's summary says per model, read once per run
        # before this command writes its own (see ``_kept``).
        self._earlier: dict[str, dict[str, RunOutcome]] = {}
        self._secrets = secrets
        self._lock = asyncio.Lock()
        self.problems: list[str] = []

    @property
    def active(self) -> bool:
        return bool(self._models)

    def folder(self, run: str) -> Path:
        return self._output_dir / run

    def paths(self) -> list[Path]:
        """The summary files written so far."""
        found = [
            self.folder(run) / name
            for run, rows in self._rows.items()
            if rows
            for name in (SUMMARY_JSON, SUMMARY_MD)
        ]
        return [path for path in found if path.is_file()]

    # -- resume --------------------------------------------------------------

    def carry_over(self) -> list[str]:
        """Take the successful rows of the last command's summaries.

        Returns one line per run saying what was found, for the progress log.
        Reads files: call it off the event loop.
        """
        notes: list[str] = []
        for run in self._rows:
            path = self.folder(run) / SUMMARY_JSON
            try:
                loaded = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                notes.append(
                    f"{run}: no readable {SUMMARY_JSON} of an earlier command "
                    "— every model runs"
                )
                continue
            rows = loaded.get("rows") if isinstance(loaded, dict) else None
            for row in rows if isinstance(rows, list) else []:
                if not isinstance(row, dict):
                    continue
                model = row.get("model")
                if (
                    model in self._models
                    and row.get("ok") is True
                    and row.get("status") == COMPLETED
                    and (self.folder(run) / str(model) / "result.json").is_file()
                ):
                    self._rows[run][str(model)] = _carried(run, row)
            kept = len(self._rows[run])
            notes.append(
                f"{run}: {kept} of {len(self._models)} model(s) succeeded in the "
                "last command and are not run again"
            )
        return notes

    def succeeded(self, run: str, model: str) -> RunOutcome | None:
        """The carried-over outcome of a model that need not run again."""
        found = self._rows.get(run, {}).get(model)
        return found if found is not None and found.resumed and found.ok else None

    # -- writing -------------------------------------------------------------

    async def record(self, outcome: RunOutcome) -> None:
        """Note one model's outcome and rewrite the summary of its run.

        A summary that cannot be written does not fail the model's run; it is
        noted in ``problems`` and the command reports it at the end.
        """
        if not self.active or outcome.name not in self._rows:
            return
        async with self._lock:
            self._rows[outcome.name][outcome.model] = outcome
            try:
                await asyncio.to_thread(self._write, outcome.name)
            except (OutputError, OSError) as failure:
                problem = (
                    f"{outcome.name}: the summary was not written "
                    f"({failure if isinstance(failure, OutputError) else type(failure).__name__})"
                )
                if problem not in self.problems:
                    self.problems.append(problem)

    def _remember_earlier(self, run: str) -> None:
        """Read what the last command's summary says, before it is replaced."""
        if run in self._earlier:
            return
        self._earlier[run] = {
            str(row.get("model")): _earlier_row(run, row)
            for row in _read_rows(self.folder(run) / SUMMARY_JSON)
            if row.get("model") in self._models and row.get("status") != REFUSED
        }

    def _kept(self, run: str, outcome: RunOutcome) -> RunOutcome:
        """The row to write for an outcome: its own, or, for a refused run,
        the one the last summary has for that model (nothing was changed)."""
        if outcome.status != REFUSED:
            return outcome
        return self._earlier.get(run, {}).get(outcome.model, outcome)

    def _ordered(self, run: str) -> list[RunOutcome]:
        rows = self._rows[run]
        return [self._kept(run, rows[model]) for model in self._models if model in rows]

    def _write(self, run: str) -> None:
        self._remember_earlier(run)
        rows = self._ordered(run)
        secrets = self._secrets()
        data = {
            "run": run,
            "models": len(self._models),
            "succeeded": sum(1 for row in rows if row.ok),
            "failed": sum(1 for row in rows if not row.ok),
            "not_run": [
                model for model in self._models if model not in self._rows[run]
            ],
            "rows": [_row(row) for row in rows],
        }
        folder = self.folder(run)
        write_private_file(
            folder,
            SUMMARY_JSON,
            json.dumps(scrub(data, secrets), indent=2, ensure_ascii=False),
            root=self._output_dir,
        )
        write_private_file(
            folder,
            SUMMARY_MD,
            str(scrub(_markdown(run, self._models, rows), secrets)),
            root=self._output_dir,
        )


def table(outcomes: Sequence[RunOutcome]) -> list[str]:
    """The outcomes of a model list as lines to print, one per model and run."""
    header = ["MODEL", "RUN", "STATUS", *(title.upper() for title, _ in _COLUMNS)]
    header += ["TIME", "ERROR"]
    body: list[list[str]] = []
    for outcome in outcomes:
        metrics = (outcome.metrics or RunMetrics()).as_dict()
        error = " ".join((outcome.error or "").split())
        if len(error) > _MAX_ERROR:
            error = error[: _MAX_ERROR - 1] + "…"
        status = outcome.status + (" (resumed)" if outcome.resumed else "")
        body.append(
            [
                outcome.model,
                outcome.name,
                status,
                *(_shown(metrics[name]) for _, name in _COLUMNS),
                _time(outcome.seconds),
                error,
            ]
        )
    widths = [
        max(len(row[index]) for row in [header, *body]) for index in range(len(header))
    ]
    return [
        "  ".join(
            cell.ljust(width) if index < len(row) - 1 else cell
            for index, (cell, width) in enumerate(zip(row, widths, strict=False))
        ).rstrip()
        for row in [header, *body]
    ]
