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
#: The keys of one window spec (see ``window_specs``): ``order`` and ``range`` are required.
_SPEC_KEYS = ("order", "range", "offset", "semiadditive")
_SPEC_TEXT = ("order", "range")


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
    if entry.get("window") is not None:
        entry["window"] = _window(where, entry["window"])
    return entry


def _window(where: str, raw: object) -> object:
    """A window as the generator writes it: one spec, or the list a to-date measure has."""
    if isinstance(raw, Mapping):
        return _spec(where, "", raw)
    if isinstance(raw, list):
        if not raw:
            raise ValueError(f"{where}: 'window' must list at least one spec")
        return [_spec(where, f" {n}", spec) for n, spec in enumerate(raw, start=1)]
    raise ValueError(f"{where}: 'window' must be an object, or a list of objects")


def _spec(where: str, number: str, raw: object) -> dict[str, object]:
    """One window spec, its keys checked: an unknown key is refused, not dropped."""
    here = f"{where}: 'window' spec{number}"
    if not isinstance(raw, Mapping):
        raise ValueError(f"{here} must be an object")
    spec = {str(key): value for key, value in raw.items()}
    unknown = sorted(set(spec) - set(_SPEC_KEYS))
    if unknown:
        raise ValueError(
            f"{here} has unknown key(s) {unknown}; allowed: {', '.join(_SPEC_KEYS)}"
        )
    for key in _SPEC_TEXT:
        value = spec.get(key)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{here} needs a non-empty text {key!r}")
    offset = spec.get("offset")
    if offset is not None and (
        isinstance(offset, bool) or not isinstance(offset, (str, int))
    ):
        raise ValueError(f"{here}: 'offset' must be text or a whole number")
    semi = spec.get("semiadditive")
    if semi is not None and not isinstance(semi, str):
        raise ValueError(f"{here}: 'semiadditive' must be text")
    return spec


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
