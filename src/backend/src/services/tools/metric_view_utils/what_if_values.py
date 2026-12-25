"""What-if parameters fixed at a value the person running the migration supplies (option ``what_if_values``).

A what-if parameter is a disconnected table of numbers (``GENERATESERIES``) and a measure reads its
choice with ``SELECTEDVALUE('Param'[Param])``. A metric view has no slicer, so without a value the
read has no meaning. With the option ``{"<Table>" or "<Table>[<column>]": <number>}`` every read of
a disconnected parameter becomes that number, before translation, so the measure is translated like
any other: ``SELECTEDVALUE('% Return Rate'[% Return Rate])/100`` reads as ``(25)/100``.

Precedence for one read: the supplied value; else the ``SELECTEDVALUE`` alternate when it is a number
(``SELECTEDVALUE(T[c], 25)``, the DAX's own result when nothing is selected); else the read stays and
the measure is not translated, with a reason that names the option. A table with a relationship to the
model is a slicer on a dimension, not a parameter: a value supplied for it is reported, not applied.

The result is not interactive: the measure's comment and the report say so. The DAX text the
measure keeps (its fingerprint, the drift monitor) is the original one; only the translation reads the
rewritten text. Public documentation for metric view parameters (``parameters:``, query-time values)
exists, but it is not used here: the constant route needs no DBR feature and no query argument.

Pure functions over the DAX text, the config and the view specs: no I/O.
"""

from __future__ import annotations

import json
import math
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass

from .data_classes import MetricViewSpec, TranslationResult
from .stated_differences import FIXED_TEXT
from .dax_condition_sql import split_top_level_args
from .ratio_under_removal import constant_value
from .what_if_parameter_route import (
    Registry,
    finish_parameters,
    has_sentinel,
    inline_parameter_measures,
    is_parameter_arithmetic,
    sentinel,
)

OPTION = "what_if_values"
MODE_OPTION = "what_if_mode"
MODES = ("parameter", "constant")
NOTE = "what-if parameter {table} fixed at {value}; not interactive in the metric view"
_HEAD = re.compile(r"\bSELECTEDVALUE\s*\(", re.IGNORECASE)
_COLUMN = re.compile(r"^\s*(?:'([^']+)'|([A-Za-z_]\w*))\s*\[\s*([^\]]+?)\s*\]\s*$")
_NUMBER = re.compile(r"^\s*(-?\d+(?:\.\d+)?)\s*$")
_BRACKET_REF = re.compile(r"\[([^\]]+)\]")


def parse_option(raw: object) -> dict[str, float]:
    """The option as ``{key: number}``. Accepts a mapping or its JSON text; blank means none.

    Raises ValueError with the reason for anything else (the tool reports it as its error).
    """
    if raw is None or (isinstance(raw, str) and not raw.strip()):
        return {}
    parsed: object = raw
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
        except ValueError as error:
            raise ValueError(f"{OPTION} is not JSON: {error}") from None
    if not isinstance(parsed, Mapping):
        raise ValueError(f'{OPTION} must be a JSON object of {{"Table": number}}')
    out: dict[str, float] = {}
    for key, value in parsed.items():
        if not isinstance(key, str) or not key.strip():
            raise ValueError(f"{OPTION} keys must be table names")
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"{OPTION}[{key!r}] must be a number")
        if not math.isfinite(float(value)):
            raise ValueError(f"{OPTION}[{key!r}] must be a finite number")
        out[key.strip()] = float(value)
    return out


@dataclass(frozen=True)
class _Read:
    start: int
    end: int
    table: str
    column: str
    alternate: str | None  # the numeric text of a numeric second argument


def _close(text: str, open_at: int) -> int | None:
    depth = 0
    quote: str | None = None
    for index in range(open_at, len(text)):
        char = text[index]
        if quote is not None:
            if char == quote:
                quote = None
            continue
        if char in "'\"":
            quote = char
        elif char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
            if depth == 0:
                return index
    return None


def _reads(dax: str) -> list[_Read]:
    found: list[_Read] = []
    for head in _HEAD.finditer(dax):
        open_at = head.end() - 1
        close = _close(dax, open_at)
        if close is None:
            continue
        args = split_top_level_args(dax[open_at + 1 : close])
        column = _COLUMN.match(args[0]) if args else None
        if column is None or len(args) not in (1, 2):
            continue
        number = _NUMBER.match(args[1]) if len(args) == 2 else None
        found.append(
            _Read(
                head.start(),
                close + 1,
                column.group(1) or column.group(2),
                column.group(3),
                number.group(1) if number else None,
            )
        )
    return found


def _connected(relationships: object) -> set[str]:
    names: set[str] = set()
    for rel in relationships if isinstance(relationships, list) else []:
        if not isinstance(rel, Mapping):
            continue
        for key in ("from_table", "to_table"):
            if rel.get(key):
                names.add(str(rel[key]).lower())
    return names


def _supplied(values: Mapping[str, float], table: str, column: str) -> float | None:
    lowered = {key.lower(): value for key, value in values.items()}
    for key in (f"{table}[{column}]".lower(), table.lower()):
        if key in lowered:
            return lowered[key]
    return None


def _literal(value: float) -> str:
    return str(int(value)) if value.is_integer() else repr(value)


def _record(
    read: _Read, value: float | None, source: str | None, connected: bool
) -> dict:
    return {
        "table": read.table,
        "column": read.column,
        "value": value,
        "source": source,
        "connected": connected,
    }


def rewrite(
    mapping: list[dict], config: Mapping[str, object] | None, relationships: object
) -> list[dict]:
    """Replace each read of a disconnected parameter that has a value (supplied or the DAX's
    alternate) by its number, in the DAX the translator reads. A measure that becomes a constant
    is inlined where another measure reads it (the rules refuse a measure that reads no table, so a
    constant could not be a view measure the dependents resolve). Each entry touched keeps its
    original DAX and the reads under ``what_if``. Returns the mapping."""
    values = parse_option((config or {}).get(OPTION))
    connected = _connected(relationships)
    registry = Registry() if parameter_mode(config) else None
    for entry in mapping:
        _rewrite_reads(entry, values, connected, registry)
    if registry is None:
        constants = _constants(mapping)
        if constants:
            for entry in mapping:
                _inline(entry, constants)
    else:
        inline_parameter_measures(mapping, registry.names)
    return mapping


def parameter_mode(config: Mapping[str, object] | None) -> bool:
    """Whether a numeric what-if is a metric view parameter (option ``what_if_mode``, default
    ``parameter``); ``constant`` fixes it at its value. Any other value is refused."""
    raw = str((config or {}).get(MODE_OPTION) or "parameter").strip().lower()
    if raw not in MODES:
        raise ValueError(f"{MODE_OPTION} must be one of: {', '.join(MODES)}")
    return raw == "parameter"


def _rewrite_reads(
    entry: dict,
    values: Mapping[str, float],
    connected: set[str],
    registry: Registry | None,
) -> None:
    dax = str(entry.get("dax_expression") or entry.get("expression") or "")
    if "SELECTEDVALUE" not in dax.upper():
        return
    reads = _reads(dax)
    if not reads:
        return
    text = dax
    records: list[dict] = []
    for read in sorted(reads, key=lambda r: r.start, reverse=True):
        if read.table.lower() in connected:
            records.append(_record(read, None, None, True))
            continue
        value = _supplied(values, read.table, read.column)
        if value is not None:
            source, literal = "supplied", _literal(value)
        elif read.alternate is not None:
            value = float(read.alternate)
            source, literal = "dax_alternate", read.alternate
        else:
            records.append(_record(read, None, None, False))
            continue
        if registry is None:
            text = text[: read.start] + f"({literal})" + text[read.end :]
            records.append(_record(read, value, source, False))
            continue
        index = registry.take(read.table, read.column, value, source)
        if index is None:
            records.append(_record(read, None, None, False))
            continue
        text = text[: read.start] + f"({sentinel(index)})" + text[read.end :]
        record = _record(read, registry.values[index], registry.sources[index], False)
        record.update(variable=registry.names[index], index=index)
        records.append(record)
    entry["what_if"] = {"original_dax": dax, "reads": records}
    entry["dax_expression"] = text


def _constants(mapping: list[dict]) -> dict[str, tuple[str, float]]:
    """``measure name -> (parameter table, value)`` for each measure whose rewritten DAX is a constant
    read from a supplied or alternate value."""
    found: dict[str, tuple[str, float]] = {}
    for entry in mapping:
        record = entry.get("what_if")
        if not isinstance(record, dict):
            continue
        fixed = [
            r for r in record["reads"] if r["value"] is not None and not r["connected"]
        ]
        value = constant_value(str(entry.get("dax_expression") or ""))
        if fixed and value is not None:
            found[str(entry.get("original_name") or "")] = (fixed[0]["table"], value)
    return found


def _inline(entry: dict, constants: Mapping[str, tuple[str, float]]) -> None:
    """Replace each reference to a constant measure by its value, ``'Table'[Name]`` (of the
    parameter table) or a bare ``[Name]``."""
    dax = str(entry.get("dax_expression") or entry.get("expression") or "")
    text = dax
    for name, (table, value) in constants.items():
        if name.lower() == str(entry.get("original_name") or "").lower():
            continue
        literal = f"({_literal(value)})"
        qualified = rf"'{re.escape(table)}'\[{re.escape(name)}\]"
        bare = rf"(?<![\w'\]])\[{re.escape(name)}\]"
        text = re.sub(f"{qualified}|{bare}", literal, text, flags=re.IGNORECASE)
    if text == dax:
        return
    record = entry.setdefault("what_if", {"original_dax": dax, "reads": []})
    record.setdefault("original_dax", dax)
    entry["dax_expression"] = text


def held_from_llm(rows: Iterable[Mapping[str, object]]) -> frozenset[str]:
    """The measures (original names, lower case) that are not offered to the LLM fallback: their
    value is decided here, and a model asked for one answers with a number of its own.

    * a measure that is only a parameter's value (``SELECTEDVALUE(T[c])/100`` with a value): this
      route translates it after the views are built (``finish``);
    * a numeric read of a disconnected parameter that has no value: it stays a gap whose reason
      names the option (``_unfixed_reason``). No model knows the value either.
    """
    held: set[str] = set()
    for entry in rows:
        record = entry.get("what_if")
        if not isinstance(record, dict):
            continue
        reads = [r for r in record.get("reads", []) if not r["connected"]]
        if not reads:
            continue
        text = str(entry.get("dax_expression") or "")
        fixed = [r for r in reads if r["value"] is not None]
        unfixed = len(fixed) < len(reads) and _numeric(
            str(record.get("original_dax") or "")
        )
        decided = is_parameter_arithmetic(text) or (
            bool(fixed) and constant_value(text) is not None
        )
        if unfixed or decided:
            held.add(str(entry.get("original_name") or "").strip().lower())
    held.discard("")
    return frozenset(held)


def _unfixed_reason(read: dict) -> str:
    return (
        f"SELECTEDVALUE of what-if parameter {read['table']}[{read['column']}]: no value. "
        f'Set the {OPTION} option, e.g. {{"{read["table"]}": <number>}}'
    )


def _numeric(dax: str) -> bool:
    """Whether a measure's read is a number: a text literal in its DAX means a text selector (a
    choice of labels), which no number fixes, so its reason stays the rules'."""
    return '"' not in dax


def _reach(names: set[str], entries: list[dict]) -> set[str]:
    """The measures that read one of ``names``, directly or through the measures that do."""
    reached = set(names)
    grown = True
    while grown:
        grown = False
        for entry in entries:
            own = str(entry.get("original_name") or "").lower()
            if not own or own in reached:
                continue
            dax = str(
                entry.get("what_if", {}).get("original_dax")
                or entry.get("dax_expression")
                or ""
            )
            refs = {ref.strip().lower() for ref in _BRACKET_REF.findall(dax)}
            if refs & reached:
                reached.add(own)
                grown = True
    return reached


def _measures(
    specs: Mapping[str, MetricViewSpec],
) -> dict[str, list[tuple[str, TranslationResult]]]:
    by_name: dict[str, list[tuple[str, TranslationResult]]] = {}
    for key, spec in specs.items():
        for measure in [*spec.measures, *spec.untranslatable]:
            name = str(measure.original_name or "").lower()
            by_name.setdefault(name, []).append((key, measure))
    return by_name


def _translate_constant(
    spec: MetricViewSpec, measure: TranslationResult, value: float
) -> None:
    """A measure whose value is a constant of the parameter is a literal measure of its view."""
    spec.untranslatable.remove(measure)
    measure.sql_expr = _literal(value)
    measure.is_translatable = True
    measure.skip_reason = ""
    measure.category = "what_if_constant"
    spec.measures.append(measure)


def _restore_entries(mapping: list[dict]) -> None:
    """The mapping's DAX is the original again (the answer reports it); the rewritten text was for
    the translation only, and its sentinels or constants must not reach the report."""
    for entry in mapping:
        record = entry.get("what_if")
        if isinstance(record, dict) and "original_dax" in record:
            entry["dax_expression"] = record["original_dax"]


def _reads_of(entry: dict) -> list[dict]:
    record = entry.get("what_if")
    return list(record.get("reads", [])) if isinstance(record, dict) else []


def _note_reads(
    found: dict,
    name: str,
    by_name: dict[str, list[tuple[str, TranslationResult]]],
    specs: Mapping[str, MetricViewSpec],
    params: dict[tuple[str, str], dict],
    direct: dict[tuple[str, str], set[str]],
    changed: set[str],
) -> None:
    for read in found["reads"]:
        key = (read["table"], read["column"])
        params.setdefault(
            key, {**read, "parameter": f"{read['table']}[{read['column']}]"}
        )
        if read["connected"]:
            continue
        direct.setdefault(key, set()).add(name)
        for measure_view, measure in by_name.get(name, []):
            if read["value"] is not None:
                if read.get("variable") is None:
                    measure.what_if_note = " · " + NOTE.format(
                        table=read["table"], value=_literal(read["value"])
                    )
                    measure.stated_difference = FIXED_TEXT.format(
                        value=_literal(read["value"])
                    )
            elif not measure.is_translatable and _numeric(found["original_dax"]):
                measure.skip_reason = _unfixed_reason(read)
                changed.add(measure_view)


def finish(
    specs: Mapping[str, MetricViewSpec],
    mapping: list[dict],
    config: Mapping[str, object] | None,
    limitations: dict,
) -> list[str]:
    """Restore the original DAX of each rewritten measure, translate the measures that are a constant
    of a fixed parameter, note the fixed parameters on the measures that read them, name the option on
    the ones that stay gaps, and record the parameter report under ``limitations["what_if_parameters"]``.
    Returns the views whose measures or reasons changed."""
    values = parse_option((config or {}).get(OPTION))
    by_name = _measures(specs)
    changed: set[str] = set()
    rewritten: dict[str, str] = {}
    params: dict[tuple[str, str], dict] = {}
    direct: dict[tuple[str, str], set[str]] = {}
    for entry in mapping:
        found = entry.get("what_if")
        if not isinstance(found, dict):
            continue
        name = str(entry.get("original_name") or "").lower()
        text = str(entry.get("dax_expression") or "")
        value = None if has_sentinel(text) else constant_value(text)
        rewritten[name] = text
        for measure_view, measure in by_name.get(name, []):
            measure.dax_expression = found["original_dax"]
            if value is not None and not measure.is_translatable:
                _translate_constant(specs[measure_view], measure, value)
                changed.add(measure_view)
        _note_reads(found, name, by_name, specs, params, direct, changed)
    reads = [r for entry in mapping for r in _reads_of(entry)]
    changed.update(finish_parameters(specs, rewritten, reads))
    _restore_entries(mapping)
    if not params and not values:
        return sorted(changed)
    report = []
    for key in sorted(params):
        param = params[key]
        readers = direct.get(key, set())
        report.append(
            {
                "parameter": param["parameter"],
                "variable": param.get("variable"),
                "value": param["value"],
                "source": param["source"],
                "connected": param["connected"],
                "measures": sorted(readers),
                "dependents": sorted(_reach(readers, mapping) - readers),
            }
        )
    known = {str(p["parameter"]).lower() for p in params.values()} | {
        str(p["table"]).lower() for p in params.values()
    }
    not_read = sorted(k for k in values if k.lower() not in known)
    limitations["what_if_parameters"] = {"parameters": report, "not_read": not_read}
    return sorted(changed)
