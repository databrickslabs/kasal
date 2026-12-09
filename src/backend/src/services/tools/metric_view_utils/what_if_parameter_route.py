"""The parameter route of a numeric what-if (``what_if_values.py``, option ``what_if_mode``: ``parameter``,
the default; ``constant`` keeps the fixed-value route).

A metric view can declare a top-level ``parameters:`` block; a measure reads the parameter by name, and
a person passes a value at query time: ``FROM <view>(<name> => <value>)``. A numeric what-if is a
parameter of this kind: the supplied value (or the DAX's own alternate) is the parameter's default, and
the measures keep the read, so the value stays interactive.

The translator must see a number while the read is rewritten (it reads literals, not parameter names),
so each parameter's read becomes a *sentinel*: a decimal literal that no DAX of a real model contains
(``0.9123456789<n>1``, one per parameter of the model, at most nine). After translation the sentinel is
replaced by the parameter's name in the SQL of each measure that carries it.

A measure that is only arithmetic over parameters (``SELECTEDVALUE(T[c])/100``) is a view measure of its
own (``pct / 100``); its dependents read its text inline, so they translate like any other measure.

Pure functions over the DAX, the mapping and the specs: no I/O.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field

from .data_classes import MetricViewSpec, TranslationResult

#: Each parameter of a model has its own sentinel; at most this many per model.
MAX_PARAMETERS = 9
_SENTINEL = re.compile(r"0\.9123456789([1-9])1")
_ARITHMETIC = re.compile(r"[\s\d.()+\-*/]*")
_BRACKET_REF = re.compile(r"\[([^\]]+)\]")
NOTE = (
    " · what-if parameter {variable} (default {value}): an interactive value; pass one at "
    "query time with FROM <view>({variable} => <value>)"
)


def sentinel(index: int) -> str:
    """The sentinel literal of parameter ``index`` (0-based). Raises ``ValueError`` past the limit."""
    if not 0 <= index < MAX_PARAMETERS:
        raise ValueError(f"at most {MAX_PARAMETERS} what-if parameters per model")
    return f"0.9123456789{index + 1}1"


def has_sentinel(text: str | None) -> bool:
    return bool(text) and _SENTINEL.search(str(text)) is not None


def sentinel_indexes(text: str | None) -> list[int]:
    """The parameter indexes whose sentinels the text carries, in order of appearance."""
    return [int(m.group(1)) - 1 for m in _SENTINEL.finditer(str(text or ""))]


def is_parameter_arithmetic(text: str | None) -> bool:
    """Whether a DAX text is only numbers, sentinels, parentheses and ``+ - * /``: a measure that is
    a what-if parameter's value and nothing else. This route translates it (``finish_parameters``)."""
    if not has_sentinel(text):
        return False
    return _ARITHMETIC.fullmatch(_SENTINEL.sub("1", str(text))) is not None


_SENTINEL_DIGITS = "9123456789"


def sentinel_violation(dax: str | None, sql: str | None) -> str | None:
    """Why a translation of a DAX that carries sentinels is refused, None when it is not.

    The sentinel stands for the parameter: it must reach the SQL as it is written, so that it can
    be replaced by the parameter's name. A translator that computes with it (``0.912345678911/100``
    written as ``0.00912345678911``) or leaves it out has fixed the measure at a number nobody
    supplied. A SQL that carries a sentinel its DAX does not have made one up."""
    wanted = set(sentinel_indexes(dax))
    found = sentinel_indexes(sql)
    text = str(sql or "")
    if text.count(_SENTINEL_DIGITS) != len(found):
        return "a what-if parameter's value was computed into a constant"
    if set(found) - wanted:
        return "a what-if parameter the DAX does not read"
    if wanted - set(found):
        return (
            "a what-if parameter the DAX reads is not in the SQL: its value was computed into "
            "a constant or left out"
        )
    return None


# What the LLM reads and writes for a parameter. A model handed the sentinel computes with it
# (``0.912345678911 / 100`` comes back as ``0.00912345678911``); handed a name it keeps the name.
_TOKEN_NAME = "what_if_parameter_{number}"
_WRAPPED_TOKEN = re.compile(
    r"\bMEASURE\s*\(\s*`?what_if_parameter_([1-9])`?\s*\)", re.IGNORECASE
)
_QUALIFIED_TOKEN = re.compile(
    r"\bsource\s*\.\s*`?what_if_parameter_([1-9])\b`?", re.IGNORECASE
)
_BARE_TOKEN = re.compile(r"`?\bwhat_if_parameter_([1-9])\b`?", re.IGNORECASE)
TOKEN_RULE = (
    "- what_if_parameter_<n> in a DAX above is a parameter of the view: a value the person "
    "who queries the view sets. Write it in the SQL verbatim, as that bare name, where the DAX "
    "has it. Never compute with it, never replace it by a number, never qualify it with "
    "source. and never wrap it in MEASURE(). Reading one is not a reason to decline.\n"
)


def sentinels_to_tokens(dax: str | None) -> str:
    """The DAX as the LLM reads it: each sentinel is the name ``what_if_parameter_<n>``."""
    return _SENTINEL.sub(
        lambda m: _TOKEN_NAME.format(number=m.group(1)), str(dax or "")
    )


def tokens_to_sentinels(sql: str | None) -> str:
    """The LLM's SQL with each ``what_if_parameter_<n>`` as its sentinel again (the form the
    rules write), also where the model qualified the name or wrapped it in ``MEASURE()``."""

    def back(match: re.Match[str]) -> str:
        return sentinel(int(match.group(1)) - 1)

    text = _WRAPPED_TOKEN.sub(back, str(sql or ""))
    text = _QUALIFIED_TOKEN.sub(back, text)
    return _BARE_TOKEN.sub(back, text)


def parameter_arithmetic_sql(text: str | None, names: Mapping[int, str]) -> str | None:
    """The SQL of a DAX text that is only numbers, sentinels, parentheses and ``+ - * /``, with each
    sentinel replaced by its parameter's name. None when the text reads anything else, or a sentinel
    has no name. DAX and Spark SQL agree on these operators (``/`` is a floating division in both)."""
    if not has_sentinel(text):
        return None
    if any(index not in names for index in sentinel_indexes(text)):
        return None
    stripped = _SENTINEL.sub("1", str(text))
    if _ARITHMETIC.fullmatch(stripped) is None:
        return None
    return _SENTINEL.sub(lambda m: names[int(m.group(1)) - 1], str(text)).strip()


def replace_sentinels(sql: str | None, names: Mapping[int, str]) -> str | None:
    """``sql`` with every sentinel replaced by its parameter's name (unknown sentinels stay)."""
    if sql is None or not has_sentinel(sql):
        return sql
    return _SENTINEL.sub(lambda m: names.get(int(m.group(1)) - 1, m.group(0)), str(sql))


def _parameter_name(column: str, taken: set[str]) -> str:
    """``what_if_`` and the column's words, unique among the names taken."""
    words = re.sub(r"[^0-9A-Za-z]+", "_", column).strip("_").lower() or "value"
    base = f"what_if_{words}"
    name, number = base, 2
    while name in taken:
        name = f"{base}_{number}"
        number += 1
    return name


@dataclass
class Registry:
    """The parameters of one model: one per disconnected table column read with a value."""

    by_key: dict[tuple[str, str], int] = field(default_factory=dict)
    names: dict[int, str] = field(default_factory=dict)
    values: dict[int, float] = field(default_factory=dict)
    sources: dict[int, str] = field(default_factory=dict)
    columns: dict[int, tuple[str, str]] = field(default_factory=dict)

    def take(self, table: str, column: str, value: float, source: str) -> int | None:
        """The index of the parameter of ``table[column]`` (created with ``value`` as its default on
        first use); None when the model already has the most parameters it can carry."""
        key = (table.lower(), column.lower())
        if key in self.by_key:
            return self.by_key[key]
        if len(self.by_key) >= MAX_PARAMETERS:
            return None
        index = len(self.by_key)
        self.by_key[key] = index
        self.names[index] = _parameter_name(column, set(self.names.values()))
        self.values[index] = value
        self.sources[index] = source
        self.columns[index] = (table, column)
        return index


def inline_parameter_measures(mapping: list[dict], names: Mapping[int, str]) -> None:
    """A measure that is only arithmetic over parameters is written into each measure that reads it,
    in parentheses, so the dependents translate like any other measure (the rules refuse a measure
    that reads no table, so the parameter measure itself is translated afterwards: ``finish``)."""
    texts: dict[str, str] = {}
    for entry in mapping:
        dax = str(entry.get("dax_expression") or "")
        if parameter_arithmetic_sql(dax, names) is not None:
            texts[str(entry.get("original_name") or "").lower()] = dax
    if not texts:
        return
    for entry in mapping:
        own = str(entry.get("original_name") or "").lower()
        dax = str(entry.get("dax_expression") or "")
        text = dax
        for name, body in texts.items():
            if name == own:
                continue
            pattern = re.compile(rf"(?:'[^']+')?\[{re.escape(name)}\]", re.IGNORECASE)
            replacement = f"({body})".replace("\\", "\\\\")
            text = pattern.sub(replacement, text)
        if text != dax:
            record = entry.setdefault("what_if", {"original_dax": dax, "reads": []})
            record.setdefault("original_dax", dax)
            entry["dax_expression"] = text


def _translate_parameter(
    spec: MetricViewSpec, measure: TranslationResult, sql: str, note: str
) -> None:
    """A parameter-only measure is a view measure of its own (like a constant one)."""
    spec.untranslatable.remove(measure)
    measure.sql_expr = sql
    measure.is_translatable = True
    measure.skip_reason = ""
    measure.category = "what_if_parameter"
    measure.what_if_note = note
    spec.measures.append(measure)


def _number(value: float) -> str:
    return str(int(value)) if float(value).is_integer() else repr(float(value))


def finish_parameters(
    specs: Mapping[str, MetricViewSpec],
    rewritten: Mapping[str, str],
    reads: list[dict],
) -> set[str]:
    """Translate the parameter-only measures, replace the sentinels of every translated SQL by the
    parameter names, note the readers and add each parameter to the views' ``parameters``. ``reads``
    are the reads of the parameter records (``variable``, ``index``, ``value``, ``table``, ``column``).
    Returns the views whose measures changed."""
    names: dict[int, str] = {}
    defaults: dict[int, float] = {}
    selectors: dict[int, str] = {}
    for read in reads:
        index = read.get("index")
        if (
            isinstance(index, int)
            and read.get("variable")
            and read.get("value") is not None
        ):
            names[index] = str(read["variable"])
            defaults[index] = float(read["value"])
            selectors[index] = f"{read['table']}[{read['column']}]"
    changed: set[str] = set()
    if not names:
        return changed
    for key, spec in specs.items():
        for measure in list(spec.untranslatable):
            text = rewritten.get(str(measure.original_name or "").lower(), "")
            sql = parameter_arithmetic_sql(text, names)
            if sql is not None and not measure.is_translatable:
                indexes = sentinel_indexes(text)
                note = _note(names, defaults, indexes)
                _translate_parameter(spec, measure, sql, note)
                changed.add(key)
        for measure in [*spec.measures, *spec.untranslatable]:
            if not has_sentinel(measure.sql_expr):
                continue
            indexes = sentinel_indexes(measure.sql_expr)
            measure.sql_expr = replace_sentinels(measure.sql_expr, names)
            measure.what_if_note = _note(names, defaults, indexes)
            changed.add(key)
        if key in changed:
            _add_parameters(spec, names, defaults, selectors)
    return changed


def _note(
    names: Mapping[int, str], defaults: Mapping[int, float], indexes: list[int]
) -> str:
    if not indexes:
        return ""
    index = indexes[0]
    return NOTE.format(variable=names[index], value=_number(defaults[index]))


def _add_parameters(
    spec: MetricViewSpec,
    names: Mapping[int, str],
    defaults: Mapping[int, float],
    selectors: Mapping[int, str],
) -> None:
    """The what-if parameters of a view: the emitter writes only those its measures read."""
    present = {str(p.get("name")) for p in spec.parameters}
    for index, name in sorted(names.items()):
        if name in present:
            continue
        spec.parameters.append(
            {
                "name": name,
                "data_type": "double",
                "default": defaults[index],
                "allowed_values": [],
                "selector": selectors[index],
                "kind": "what_if",
            }
        )
