"""The order of a metric view's measures: a measure after the measures it reads.

A metric view resolves ``MEASURE(x)`` only against measures defined BEFORE the one that reads
it. A measure listed ahead of one it reads fails to deploy with "x cannot be resolved",
although x is in the view (checked on a warehouse). The translation order is not a dependency
order: a ratio can be translated before its numerator.

``order_by_dependencies`` moves each measure behind the measures of the same list it reads
and keeps the given order otherwise. Measures in a cycle keep their place.

That is not enough across lists: the YAML writer emits its sections in a fixed order
(DAX-translated, SWITCH-decomposed, aggregated columns), so a DAX measure that reads a
SWITCH-decomposed one was still written first (``multi_fact_ft_planning_ft_qse``:
``MEASURE(sl_kbi_wrapper_bp)`` above its definition, UNRESOLVED_COLUMN on deploy).
``dependency_runs`` orders the sections' measures together, keeping the given order wherever it
already works, and cuts the result into runs of one section, each written under its own
header. With no reference across sections it returns the sections as they are.

Pure functions: no I/O.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from typing import Any, TypeVar

_MEASURE_REF = re.compile(r"\bMEASURE\(\s*`?(\w+)`?\s*\)", re.IGNORECASE)


def order_by_dependencies(measures: list) -> None:
    """Reorder ``measures`` (objects with ``measure_name`` and ``sql_expr``) in place."""
    names = [str(getattr(m, "measure_name", "")).lower() for m in measures]
    position = {name: i for i, name in enumerate(names)}
    reads = [
        {
            position[ref.lower()]
            for ref in _MEASURE_REF.findall(str(getattr(m, "sql_expr", "") or ""))
            if ref.lower() in position and position[ref.lower()] != i
        }
        for i, m in enumerate(measures)
    ]
    if not any(any(dep > i for dep in deps) for i, deps in enumerate(reads)):
        return  # nothing reads a later measure
    placed: list[int] = []
    done: set[int] = set()
    pending = list(range(len(measures)))
    while pending:
        ready = [i for i in pending if reads[i] <= done]
        if not ready:
            placed += pending  # a cycle: left as it is
            break
        first = ready[0]
        placed.append(first)
        done.add(first)
        pending.remove(first)
    measures[:] = [measures[i] for i in placed]


M = TypeVar("M")


def _reads(measure: Any) -> set[str]:
    sql = str(getattr(measure, "sql_expr", "") or "")
    return {ref.lower() for ref in _MEASURE_REF.findall(sql)}


def dependency_runs(
    buckets: Sequence[tuple[str, Sequence[M]]],
) -> list[tuple[str, list[M]]]:
    """``[(kind, measures)]``: the measures of all ``buckets`` in dependency order, cut into
    runs of one kind. Each step takes the earliest measure whose references are all written
    (a cycle: the earliest left), so without a forward reference this is ``buckets`` itself,
    empty ones left out."""
    items = [(kind, m) for kind, measures in buckets for m in measures]
    index = {
        str(getattr(m, "measure_name", "")).lower(): i for i, (_, m) in enumerate(items)
    }
    needs = [
        {index[ref] for ref in _reads(m) if ref in index} - {i}
        for i, (_, m) in enumerate(items)
    ]
    written: set[int] = set()
    remaining = list(range(len(items)))
    runs: list[tuple[str, list[M]]] = []
    while remaining:
        ready = next((i for i in remaining if needs[i] <= written), remaining[0])
        remaining.remove(ready)
        written.add(ready)
        kind, measure = items[ready]
        if runs and runs[-1][0] == kind:
            runs[-1][1].append(measure)
        else:
            runs.append((kind, [measure]))
    return runs
