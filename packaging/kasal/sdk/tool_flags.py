"""What a run's tools flagged in their answers without failing: warnings, and a partial read.

A tool that could do its work, but not all of it, says so in its answer:

``warnings``   a list of texts. Something the reader should know (an optional
               source was not available, a fallback was used). The run is as
               successful as it was without them; each is printed and written
               to ``result.json`` under ``tool_warnings``.
``degraded``   a list of names. Inputs the tool could not read although the
               model has them (the Pipeline Config Generator names
               ``table_sources`` when no table's Power Query could be read,
               ``model_definition`` when its TMDL kept failing).
               What the tool built from the rest is not a result of the whole
               model, so **a run with a degraded answer did not succeed**: its
               status is ``FAILED``, so the last successful outputs of its folder
               stay in place, and the files the next run would read from it
               (``pipeline_config.json`` and the hand-off files) are not written
               to the run's ``.failed/`` folder either. They are named in
               ``result.json`` under ``withheld``.

A tool that could not do its work at all answers with an error instead
(``kasal.sdk.tool_errors``).

The answers are read where the errors are: in the run's result, then in the
tool calls its trace records. The texts are the tools' own and can quote a
request, so they are scrubbed like every other text before they are shown or
written (``artifacts.write_run_outputs`` does it).
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping, Sequence

from kasal.sdk.run_folders import FAILED_FOLDER
from kasal.sdk.tool_errors import as_json_object, unwrapped

__all__ = [
    "DEGRADED_KEY",
    "WARNINGS_KEY",
    "ToolFlags",
    "degraded_reason",
    "tool_flags",
    "withheld_note",
]

WARNINGS_KEY = "warnings"
DEGRADED_KEY = "degraded"

_MAX_JSON_DEPTH = 6
_MAX_WARNING_SHOWN = 300
# Data and definitions a tool hands on, not statements about the run: a key of
# the same name inside them means something else.
_NOT_SEARCHED = frozenset(
    {
        "yaml",
        "sql",
        "proposed_config",
        "measures_json",
        "mquery_json",
        "relationships_json",
        "visual_usage_index",
        "implicit_column_measures",
        "report_scope",
        "semantic_snapshot",
    }
)


@dataclass(frozen=True)
class ToolFlags:
    """The warnings and the degraded inputs of a run's tool answers, each once."""

    warnings: tuple[str, ...] = ()
    degraded: tuple[str, ...] = ()


def _texts(value: Any) -> list[str]:
    """The non-empty texts of a list (or a single text); anything else is none."""
    if isinstance(value, str):
        value = [value]
    if not isinstance(value, (list, tuple)):
        return []
    return [item.strip() for item in value if isinstance(item, str) and item.strip()]


def _collect(value: Any, depth: int, warnings: list[str], degraded: list[str]) -> None:
    if depth > _MAX_JSON_DEPTH:
        return
    if isinstance(value, str):
        parsed = as_json_object(value)
        if parsed is not None:
            _collect(parsed, depth + 1, warnings, degraded)
        return
    if isinstance(value, (list, tuple)):
        for item in value:
            _collect(item, depth + 1, warnings, degraded)
        return
    if not isinstance(value, Mapping):
        return
    warnings.extend(_texts(value.get(WARNINGS_KEY)))
    degraded.extend(_texts(value.get(DEGRADED_KEY)))
    for key, item in value.items():
        if key not in _NOT_SEARCHED and key not in (WARNINGS_KEY, DEGRADED_KEY):
            _collect(item, depth + 1, warnings, degraded)


def tool_flags(result: Any, answers: Sequence[Mapping[str, Any]] = ()) -> ToolFlags:
    """What the tools of a run flagged.

    Args:
        result: The run record's ``result``.
        answers: The tool answers of the run's trace
            (``tool_errors.trace_tool_answers``).
    """
    warnings: list[str] = []
    degraded: list[str] = []
    _collect(unwrapped(result), 0, warnings, degraded)
    for answer in answers:
        _collect(answer, 0, warnings, degraded)
    return ToolFlags(tuple(dict.fromkeys(warnings)), tuple(dict.fromkeys(degraded)))


def degraded_reason(
    degraded: Sequence[str], warnings: Sequence[str], withheld: Sequence[str]
) -> str:
    """Why a completed run with a degraded tool answer counts as failed."""
    missing = ", ".join(degraded)
    because = ""
    if warnings:
        first = " ".join(warnings[0].split())
        if len(first) > _MAX_WARNING_SHOWN:
            first = first[: _MAX_WARNING_SHOWN - 1] + "…"
        more = len(warnings) - 1
        because = f" ({first}" + (f"; and {more} more warning(s))" if more else ")")
    kept_back = (
        f"; {', '.join(withheld)} were not written, so that a later run cannot "
        "build on them"
        if withheld
        else ""
    )
    return (
        "the run completed but its tool read the model only in part: "
        f"{missing} missing{because} — run it again; what it produced is not a "
        f"result of the whole model{kept_back}"
    )


def withheld_note(path: Path) -> str:
    """For a file a run reads from an earlier one and does not find: whether that
    run withheld it. The run is the latest one that did not succeed, whose
    ``result.json`` is in ``.failed/``. Empty when it did not withhold the file,
    or when that ``result.json`` cannot be read.
    """
    try:
        record = json.loads(
            (path.parent / FAILED_FOLDER / "result.json").read_text(encoding="utf-8")
        )
    except (OSError, ValueError):
        return ""
    if not isinstance(record, dict) or path.name not in _texts(record.get("withheld")):
        return ""
    missing = ", ".join(_texts(record.get(DEGRADED_KEY))) or "a part of the model"
    return (
        f" — the last run of {path.parent.name!r} read the model only in part "
        f"({missing} missing) and did not write this file; run it again"
    )
