"""The generator's ``manual_overrides`` option: hand-written SQL for a measure.

Shape: ``{table key: [{"name", "expr", "original_name"?, "comment"?, "window"?}]}``,
as a mapping or as its JSON text. It is the ``manual_overrides`` section of the
pipeline config (``src/docs/UCMV_PIPELINE_CONFIG_GUIDE.md``) given as an option of
the tool, and is merged into that section. An entry's ``expr`` is emitted as the
measure's SQL as it stands, so a malformed value is refused before anything is
generated instead of being dropped with a log line or failing mid-pipeline.

The reconciliation loop passes the same shape as an argument to carry the measures
that already reconciled into the next cycle.
"""

from __future__ import annotations

import json
from collections.abc import Mapping

ManualOverrides = dict[str, list[dict[str, object]]]

_TEXT_KEYS = ("name", "expr", "original_name", "comment")
_REQUIRED = ("name", "expr")
_SHAPE = 'expected {"<table key>": [{"name": "...", "expr": "<SQL>"}]}'


def _entry(table: str, position: int, raw: object) -> dict[str, object]:
    where = f"manual_overrides: entry {position} of {table!r}"
    if not isinstance(raw, Mapping):
        raise ValueError(f"{where} must be an object; {_SHAPE}")
    entry = {str(key): value for key, value in raw.items()}
    for key in _TEXT_KEYS:
        value = entry.get(key)
        if value is None and key not in _REQUIRED:
            continue
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{where} needs a non-empty text {key!r}")
    window = entry.get("window")
    if window is not None and not isinstance(window, Mapping):
        raise ValueError(f"{where}: 'window' must be an object")
    return entry


def parse_manual_overrides(raw: object) -> ManualOverrides:
    """``raw`` (a mapping, its JSON text, or nothing) as validated overrides.

    Raises ``ValueError`` naming the first thing that is wrong.
    """
    if raw is None or raw == "" or raw == {}:
        return {}
    if isinstance(raw, str):
        if not raw.strip():
            return {}
        try:
            raw = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise ValueError(f"manual_overrides is not valid JSON: {exc}") from exc
    if not isinstance(raw, Mapping):
        raise ValueError(f"manual_overrides must be an object by table key; {_SHAPE}")
    parsed: ManualOverrides = {}
    for table, entries in raw.items():
        if not isinstance(entries, list):
            raise ValueError(
                f"manual_overrides: {str(table)!r} must be a list of entries; {_SHAPE}"
            )
        parsed[str(table)] = [
            _entry(str(table), position, entry)
            for position, entry in enumerate(entries, start=1)
        ]
    return parsed


def combined_manual_overrides(argument: object, configured: object) -> ManualOverrides:
    """The overrides of one call: the argument's, then the configured ones.

    Both apply. For a measure named in both, the argument's entry is the one
    kept (the pipeline takes the first override of a measure).
    """
    combined = parse_manual_overrides(argument)
    for table, entries in parse_manual_overrides(configured).items():
        named = {entry["name"] for entry in combined.get(table, [])}
        combined.setdefault(table, []).extend(
            entry for entry in entries if entry["name"] not in named
        )
    return combined


def manual_overrides_of(
    arguments: Mapping[str, object], configured: Mapping[str, object]
) -> ManualOverrides:
    """The overrides of one call, from its arguments and the tool's configuration."""
    return combined_manual_overrides(
        arguments.get("manual_overrides"), configured.get("manual_overrides")
    )
