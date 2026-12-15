"""Read the tools' answers out of the folders a headless run wrote.

A run leaves ``result.json`` (the run record with its result) and
``traces.jsonl`` (one trace event per line) in ``<output_dir>/<run name>/``.
A crew's result is its tool's answer when the agent returned it unchanged;
otherwise the answer is in the trace of the tool call. Both are searched, the
result first.

An answer is recognised by its shape, wherever it sits:

- metric view generator: ``yaml`` and ``sql``, both by view;
- deployer, mode ``deploy``: ``deployment_results``;
- deployer, mode ``check``: ``mode`` is ``check`` and ``results``;
- reconciliation: ``views`` and ``overall``.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping

from kasal.sdk.tool_errors import as_json_object, trace_tool_answers, unwrapped

__all__ = [
    "RunFolder",
    "SourceError",
    "is_check_answer",
    "is_deploy_answer",
    "is_generator_answer",
    "is_reconciliation_answer",
    "read_run_folder",
    "total_run_time",
]

_MAX_DEPTH = 6
_Shape = Callable[[Mapping[str, Any]], bool]


class SourceError(ValueError):
    """A run folder does not hold what was asked of it."""


def is_generator_answer(value: Mapping[str, Any]) -> bool:
    return isinstance(value.get("yaml"), dict) and isinstance(value.get("sql"), dict)


def is_deploy_answer(value: Mapping[str, Any]) -> bool:
    return isinstance(value.get("deployment_results"), dict)


def is_check_answer(value: Mapping[str, Any]) -> bool:
    return value.get("mode") == "check" and isinstance(value.get("results"), dict)


def is_reconciliation_answer(value: Mapping[str, Any]) -> bool:
    return isinstance(value.get("views"), dict) and isinstance(
        value.get("overall"), dict
    )


def _find(value: Any, shape: _Shape, depth: int = 0) -> dict[str, Any] | None:
    if depth > _MAX_DEPTH:
        return None
    if isinstance(value, str):
        parsed = as_json_object(value)
        return _find(parsed, shape, depth + 1) if parsed is not None else None
    children: Iterable[Any]
    if isinstance(value, Mapping):
        if shape(value):
            return dict(value)
        children = value.values()
    elif isinstance(value, (list, tuple)):
        children = value
    else:
        return None
    for child in children:
        found = _find(child, shape, depth + 1)
        if found is not None:
            return found
    return None


def _moment(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        return datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        return None


@dataclass(frozen=True)
class RunFolder:
    """One run's folder, read.

    Attributes:
        path: The folder.
        record: The content of ``result.json``.
        answers: The tools' answers the trace holds, oldest first.
        unreadable: Tools whose answer the trace holds only in part.
    """

    path: Path
    record: Mapping[str, Any]
    answers: tuple[Mapping[str, Any], ...]
    unreadable: tuple[str, ...]

    def answer(self, shape: _Shape) -> dict[str, Any] | None:
        """The newest answer of that shape: in the result, else in the trace."""
        found = _find(unwrapped(self.record.get("result")), shape)
        if found is not None:
            return found
        for answer in reversed(self.answers):
            found = _find(answer, shape)
            if found is not None:
                return found
        return None

    def required(self, shape: _Shape, what: str) -> dict[str, Any]:
        found = self.answer(shape)
        if found is None:
            cut = (
                f" The trace holds only the beginning of the answer of "
                f"{', '.join(self.unreadable)}."
                if self.unreadable
                else ""
            )
            raise SourceError(
                f"{self.path} holds no {what}: it is neither the run's result "
                f"nor the answer of a tool call in traces.jsonl.{cut}"
            )
        return found

    @property
    def run_time_seconds(self) -> float | None:
        """``completed_at`` minus ``started_at`` of the run record; ``None`` without both."""
        started = _moment(
            self.record.get("started_at") or self.record.get("created_at")
        )
        completed = _moment(self.record.get("completed_at"))
        if started is None or completed is None:
            return None
        try:
            seconds = (completed - started).total_seconds()
        except TypeError:  # one moment has a time zone and the other has none
            return None
        return round(seconds, 1) if seconds >= 0 else None


def read_run_folder(path: Path) -> RunFolder:
    """Read ``result.json`` and ``traces.jsonl`` of one run folder.

    Raises:
        SourceError: there is no readable ``result.json``.
    """
    folder = Path(path)
    result_file = folder / "result.json"
    try:
        record = json.loads(result_file.read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        raise SourceError(
            f"{result_file} cannot be read ({type(error).__name__}): is {folder} "
            "the output folder of a finished run?"
        ) from None
    if not isinstance(record, dict):
        raise SourceError(f"{result_file} is not a run record")
    traces: list[dict[str, Any]] = []
    trace_file = folder / "traces.jsonl"
    if trace_file.is_file():
        for line in trace_file.read_text(encoding="utf-8").splitlines():
            parsed = as_json_object(line)
            if parsed is not None:
                traces.append(parsed)
    answers, unreadable = trace_tool_answers(traces)
    return RunFolder(folder, record, tuple(answers), tuple(unreadable))


def total_run_time(folders: Iterable[RunFolder]) -> float | None:
    """The run times added up; ``None`` when any of them is unknown."""
    times = [folder.run_time_seconds for folder in folders]
    if not times or any(seconds is None for seconds in times):
        return None
    return round(sum(seconds for seconds in times if seconds is not None), 1)
