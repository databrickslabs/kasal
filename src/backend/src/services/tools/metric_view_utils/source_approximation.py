"""A table source read past a row limit: exact, exact for a declared parameter value, or an
approximation (or, with ``approximations: off``, no source).

The config generator reads a ``Table.Combine`` whose member keeps only its first N rows through
a model parameter that has a value (``if RowLimit > 0 then Table.FirstN(Source, RowLimit) else
Source`` with ``RowLimit = 1000`` on a development copy) with ALL its rows: what the model reads
where the parameter is not set (``m_combine``). Its ``mquery_json`` entry carries the limits
(``row_limits``: member, step, parameter, value), the label for the model's values
(``source_approximation``) and why the read is not exact (``exact_refusal``). The first N rows
are never reproduced in SQL: M's row order is not defined for a SQL source, so no ``LIMIT``
names the rows Power BI kept.

The generator decides per table, in this order (``apply_option``):

1. **The limit does not bind**: every limited member returns at most N rows
   (``source_row_counts: {member: rows}`` in the config, counted on the warehouse by whoever
   runs the generator). ``Table.FirstN(t, N)`` is then the identity: the source is exact, no
   label.
2. **A declared value** (``m_parameter_values: {RowLimit: null}`` in the config: the production
   value). Null or a value that is not positive takes the M's ``else`` branch, which is the read:
   exact for that value, and every measure on the table states the difference ("equal to Power
   BI where RowLimit is not set ..."). A declared positive value is a limit like the model's
   own, checked against the counts with that value.
3. **Otherwise** the limit binds: with ``approximations: label`` (the default) every measure on
   the table, and every measure whose DAX reads the table, carries the APPROXIMATION label and
   it reaches their dependents (``approximations.inherit``); with ``approximations: off`` the
   entry becomes the config generator's refusal entry (no source, ``exact_refusal`` given with
   every measure on the table).

Pure functions; no I/O.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass

from . import approximations
from .data_classes import MetricViewSpec, TranslationResult

ENTRY_KEY = "source_approximation"
STATED_KEY = "source_stated_difference"
LIMITS_KEY = "row_limits"
REFUSAL_KEY = "exact_refusal"
RAW_KEY = "raw_mquery"
#: Config keys: rows per member query, and declared parameter values.
COUNTS_OPTION = "source_row_counts"
VALUES_OPTION = "m_parameter_values"


@dataclass(frozen=True)
class Limit:
    member: str
    parameter: str
    value: float


def shown(value: float) -> str:
    """A number as Power Query writes it: ``1000``, not ``1000.0``."""
    return str(int(value)) if float(value).is_integer() else f"{value:g}"


def row_limit_text(limits: Iterable[tuple[str, float]]) -> str:
    """The APPROXIMATION of a table read with all rows past ``(parameter, value)`` limits."""
    pairs = list(dict.fromkeys((p, shown(v)) for p, v in limits))
    if not pairs:
        return ""
    counts = " or ".join(dict.fromkeys(n for _, n in pairs))
    params = ", ".join(f"{p} = {n}" for p, n in pairs)
    names = list(dict.fromkeys(p for p, _ in pairs))
    verb = "are" if len(names) > 1 else "is"
    return (
        f"{approximations.ROW_LIMIT_TEXT}{counts} rows ({params}); the view reads all rows; "
        f"equal to Power BI only where {' and '.join(names)} {verb} not set"
    )


def _declared_text(declared: Iterable[Limit]) -> str:
    items = list(dict.fromkeys((lim.parameter, shown(lim.value)) for lim in declared))
    names = " and ".join(dict.fromkeys(p for p, _ in items))
    model = ", ".join(f"{p} = {n}" for p, n in items)
    return (
        f"equal to Power BI where {names} is not set, the value declared in "
        f"{VALUES_OPTION}; this copy of the model has {model} and keeps only the first rows"
    )


def _limits(entry: Mapping[str, object]) -> list[Limit]:
    out: list[Limit] = []
    listed = entry.get(LIMITS_KEY)
    for raw in listed if isinstance(listed, list) else []:
        if not isinstance(raw, Mapping):
            continue
        value = _number(raw.get("value"))
        if value is not None and raw.get("parameter"):
            out.append(
                Limit(str(raw.get("member") or ""), str(raw["parameter"]), value)
            )
    return out


def _number(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        return None
    try:
        return float(value)
    except ValueError:
        return None


def _decide(
    limits: list[Limit], config: Mapping[str, object]
) -> tuple[list[tuple[str, float]], list[Limit]]:
    """``(binding limits as (parameter, value), limits made exact by a declared value)``."""
    raw_counts = config.get(COUNTS_OPTION)
    counts: Mapping[str, object] = raw_counts if isinstance(raw_counts, Mapping) else {}
    raw_declared = config.get(VALUES_OPTION)
    declared: Mapping[str, object] = (
        raw_declared if isinstance(raw_declared, Mapping) else {}
    )
    binding: list[tuple[str, float]] = []
    by_declaration: list[Limit] = []
    for lim in limits:
        value = lim.value
        if lim.parameter in declared:
            new = _number(declared[lim.parameter])
            if new is None or new <= 0:
                by_declaration.append(lim)
                continue
            value = new
        rows = _number(counts.get(lim.member)) if lim.member else None
        if rows is not None and rows <= value:
            continue  # at most N rows: Table.FirstN keeps them all
        binding.append((lim.parameter, value))
    return binding, by_declaration


def _refusal(entry: Mapping[str, object]) -> dict:
    return {
        "table_name": entry.get("table_name"),
        "transpiled_sql": str(entry.get(RAW_KEY) or "Table.Combine({})"),
        "validation_passed": "Yes",
        "source_refusal": str(entry.get(REFUSAL_KEY) or entry.get(ENTRY_KEY) or ""),
    }


def apply_option(
    entries: list[dict], config: Mapping[str, object] | None
) -> list[dict]:
    """The ``mquery_json`` entries as the generator reads them (see the module doc for the order):
    an entry with row limits is exact, exact with a stated difference, approximated, or (with
    ``approximations: off``) the config generator's refusal entry."""
    cfg = config or {}
    label = approximations.enabled(cfg)
    out: list[dict] = []
    for entry in entries or []:
        if not (
            isinstance(entry, dict) and (entry.get(ENTRY_KEY) or entry.get(LIMITS_KEY))
        ):
            out.append(entry)
            continue
        limits = _limits(entry)
        binding, declared = _decide(limits, cfg) if limits else ([], [])
        if limits and not binding:
            kept = {k: v for k, v in entry.items() if k not in (ENTRY_KEY, REFUSAL_KEY)}
            if declared:
                kept[STATED_KEY] = _declared_text(declared)
            out.append(kept)
        elif not label:
            out.append(_refusal(entry))
        else:
            text = (
                row_limit_text(binding) if binding else str(entry.get(ENTRY_KEY) or "")
            )
            out.append({**entry, ENTRY_KEY: text})
    return out


def labels(mquery_tables: Mapping[str, object], key: str = ENTRY_KEY) -> dict[str, str]:
    """``{table: text}`` of the tables whose source carries ``key`` (``TableInfo`` field)."""
    found: dict[str, str] = {}
    for name, info in (mquery_tables or {}).items():
        text = str(getattr(info, key, "") or "")
        if text:
            found[str(name)] = text
    return found


def _reads(table: str) -> re.Pattern[str]:
    """``'Table'[`` or ``Table[`` in DAX (a column of the table)."""
    name = re.escape(table)
    quoted = re.escape(table.replace("'", "''"))
    return re.compile(rf"(?:'{quoted}'|(?<![\w'.]){name})\s*\[", re.IGNORECASE)


def _texts(
    key: str,
    spec: MetricViewSpec,
    measure: TranslationResult,
    tables: Mapping[str, str],
    patterns: Mapping[str, re.Pattern[str]],
) -> list[str]:
    own = tables.get(spec.fact_table_key) or tables.get(key) or ""
    texts = [own] if own else []
    dax = measure.dax_expression or ""
    texts += [
        t for name, t in tables.items() if t not in texts and patterns[name].search(dax)
    ]
    return texts


def _mark(
    specs: Mapping[str, MetricViewSpec], tables: Mapping[str, str], field: str
) -> list[str]:
    if not tables:
        return []
    patterns = {table: _reads(table) for table in tables}
    changed: set[str] = set()
    for key, spec in specs.items():
        for measure in spec.measures:
            if measure.helper_of:
                continue
            for text in _texts(key, spec, measure, tables, patterns):
                current = str(getattr(measure, field) or "")
                if text in current:
                    continue
                setattr(measure, field, f"{current}; {text}" if current else text)
                changed.add(key)
    return sorted(changed)


def label_measures(
    specs: Mapping[str, MetricViewSpec], mquery_tables: Mapping[str, object]
) -> list[str]:
    """Each table's measures, and those whose DAX reads the table: the APPROXIMATION of a source
    read past a binding row limit, and the stated difference of one exact for a declared value.
    An existing text is kept and gains this one. Returns the changed views. Run before the
    approximations are propagated and listed (``approximations.finish``)."""
    changed = set(_mark(specs, labels(mquery_tables, STATED_KEY), "stated_difference"))
    changed.update(_mark(specs, labels(mquery_tables, ENTRY_KEY), "approximation"))
    return sorted(changed)
