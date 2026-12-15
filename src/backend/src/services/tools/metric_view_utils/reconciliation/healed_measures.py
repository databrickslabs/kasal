"""The measures deploy healing removed, by Power BI name, and the reasons that name it.

When a view fails to deploy, healing takes out what the error names (or, by bisection, the
measure that makes it fail) and deploys the rest (``ucmv_recon_heal``). The generator's own
answer was written before that, so a measure allocated to a second table kept that table's
entry, "Covered on primary table (secondary allocation)": the measure looked covered while it
was in no deployed view. Here each such entry carries the heal reason instead (the deploy error,
e.g. Unity Catalog refusing ``NULLIF(...) FILTER (...)``), and is flagged ``removed_on_deploy``:
the review list counts the measure once, as removed on deploy, on the view it was removed from.

Pure functions over the answer; no I/O.
"""

from __future__ import annotations

import re
from collections.abc import Mapping

import yaml

from ..raw_fields import RawMap, as_list, as_map

#: Key set on an untranslated entry whose measure deploy healing removed from its own view.
REMOVED_KEY = "removed_on_deploy"
_HEALED_MEASURE = re.compile(r"^measure\s+(\S+)")


def _last_cycle(output: Mapping[str, object]) -> RawMap:
    cycles = as_list(output.get("cycles"))
    return as_map(cycles[-1]) if cycles else {}


def _emitted(yaml_text: object) -> set[str]:
    try:
        spec = as_map(yaml.safe_load(str(yaml_text or "")))
    except yaml.YAMLError:
        return set()
    return {str(as_map(m).get("name")) for m in as_list(spec.get("measures"))}


def healed_by_name(output: Mapping[str, object]) -> dict[str, tuple[str, str]]:
    """``{Power BI measure: (view, heal note)}`` for the measures healing removed and that no
    deployed view still holds."""
    removed: dict[tuple[str, str], str] = {}
    for view, notes in as_map(_last_cycle(output).get("deploy_healed")).items():
        for note in as_list(notes):
            found = _HEALED_MEASURE.match(str(note))
            if found:
                removed[(str(view), found.group(1))] = str(note)
    if not removed:
        return {}
    built = as_map(output.get("yaml"))
    still: set[str] = set()
    out: dict[str, tuple[str, str]] = {}
    for view, rows in as_map(output.get("resolved_measures_by_table")).items():
        emitted = _emitted(built.get(view))
        for raw in as_list(rows):
            entry = as_map(raw)
            name = str(entry.get("original_name") or "")
            measure = str(entry.get("measure_name") or "")
            if not name or entry.get("helper_of"):
                continue
            note = removed.get((str(view), measure))
            if note:
                out.setdefault(name, (str(view), note))
            elif measure in emitted:
                still.add(name)
    return {name: found for name, found in out.items() if name not in still}


def heal_reason(view: str, note: str) -> str:
    return f"removed on deploy from {view}, not deployed: {note}"


def with_heal_reasons(output: Mapping[str, object]) -> list[dict[str, object]]:
    """``untranslatable_items`` with each entry of a measure healing removed carrying the heal
    reason and ``removed_on_deploy`` (module docstring)."""
    healed = healed_by_name(output)
    items = [dict(as_map(raw)) for raw in as_list(output.get("untranslatable_items"))]
    for item in items:
        found = healed.get(str(item.get("original_name") or ""))
        if found is not None:
            item["skip_reason"] = heal_reason(*found)
            item[REMOVED_KEY] = found[0]
    return items
