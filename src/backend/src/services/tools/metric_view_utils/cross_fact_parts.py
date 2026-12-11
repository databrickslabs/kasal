"""Measures over several facts placed on their main fact as approximations (``approximations: label``).

A measure whose columns are in more than one fact has no view of its own: a view reads one fact.
With ``multi_fact_views: conformed`` a combined view may hold it. When none does (the facts share
no conformed dimension as a group, or the group placed nothing), the measure is in no view and says
why (``multi_fact_builder.REASON_KEY``). This pass places such a measure on its main fact (the fact
its DAX reads most often), as an approximation, when each other fact shares a key with it:

* the key of a pair of facts is a direct join of both to one dimension on the same dimension column
  (``multi_fact_builder._identity``): the facts are conformed on it;
* the other fact's part is its column summed by those keys, pre-aggregated to one row per key and
  LEFT JOINed to the main fact's source on the keys, so the main fact's rows never fan out;
* the part is written on the first row of each key only (``ROW_NUMBER() OVER (PARTITION BY keys)``),
  so a ``SUM`` over the rows of the view adds each key's part once, and the measure reads it in
  place of ``SUM(<other fact>[column])``. It is then translated like any measure of the main fact.

A DAX the rewrite cannot express (an AVERAGE or a filter on the other fact, a measure of it that
reads it another way, a column that is not in the fact) is refused: the measure stays in no view and
the reason is added to its own. The label says what differs: keys the other fact has and the main
fact does not are not included, and a filter on another column of the main fact that removes a key's
first row removes that key's part too. Counted as an approximation everywhere approximations are.

Off unless ``approximations`` is ``label``; placed only with ``approximation_scope: all`` (the scope
that offers the other approximations to the LLM round). It needs no LLM. Pure over the specs: the
source change is the same wrapping as the other source queries (``source_template.wrap_fact_source``).
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Protocol

from . import approximations, static_ranks
from .approximation_homes import main_fact
from .data_classes import MetricViewSpec, TableInfo, TranslationResult
from .multi_fact_builder import REASON_KEY, _fact_keys_of, _identity
from .slicer_selection_rows import facts_read
from .source_template import Names, wrap_fact_source
from .sql_blank_arithmetic import blank_as_zero_sums
from .sql_measure_sanitizer import rejection_reason
from .utils import to_snake_case

PREFIX = "_kasal_part_"
_KEY = "_kasal_key_"
_SOURCE = "_kpt_src"
_TABLE = "_kpt_t"
_SUM = re.compile(
    r"\bSUM\s*\(\s*(?:'((?:[^']|'')+)'|([A-Za-z_]\w*))\s*\[\s*([^\]]+?)\s*\]\s*\)",
    re.IGNORECASE,
)
_BARE = re.compile(r"(?<![\w'\]])\[([^\]]+)\]")
_PLAIN = re.compile(r"^[A-Za-z_]\w*$")


class Translator(Protocol):
    """What the pass needs of ``DaxTranslator``."""

    def translate(self, measure: dict, table_key: str) -> TranslationResult: ...


class Refused(Exception):
    """A measure the pass does not place; the message is the reason."""


@dataclass(frozen=True)
class _Other:
    """What the main fact's source takes from one other fact."""

    fact: str  # the other fact's table key
    main_keys: tuple[str, ...]  # the main fact's columns, paired with ``other_keys``
    other_keys: tuple[str, ...]  # the other fact's columns the keys are joined on
    columns: tuple[
        tuple[str, str], ...
    ]  # (source column name, the other fact's column)


@dataclass
class _Placed:
    """A measure that will be placed on ``main``: its translation and the parts it reads."""

    main: str
    row: dict
    result: TranslationResult
    others: list[_Other]


def _key(name: object) -> str:
    return re.sub(r"\s+", "", str(name or "")).lower()


def _dax_of(row: Mapping[str, object]) -> str:
    return str(row.get("dax_expression") or row.get("expression") or "")


def _name(row: Mapping[str, object]) -> str:
    return str(row.get("original_name") or row.get("measure_name") or "")


def _quote(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def _table_of(match: re.Match) -> str:
    return str((match.group(1) or "").replace("''", "'") or match.group(2) or "")


def _physical(info: TableInfo, column: str) -> str | None:
    """The table's column the DAX column names; None when the table does not have it."""
    names: list[str] = list(info.group_by_columns or [])
    for agg in info.aggregate_columns or []:
        names += [str(agg.get("name") or ""), str(agg.get("source_col") or "")]
    names += [str(c.get("name") or "") for c in info.calculated_columns or []]
    wanted = _key(column).replace("_", "")
    for name in names:
        if name and _key(name).replace("_", "") == wanted:
            return name
    if not names and _PLAIN.match(column):
        return column
    return None


def _shared_keys(
    main: MetricViewSpec, other: MetricViewSpec
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """The keys two facts share: their direct joins to one dimension on the same column, paired
    (main column, other column). Empty when they share none."""
    pairs: list[tuple[str, str]] = []
    for mine in main.joins or []:
        mine_keys = _fact_keys_of(mine)
        if not mine_keys:
            continue
        identity = _identity(mine)
        for theirs in other.joins or []:
            theirs_keys = _fact_keys_of(theirs)
            if (
                theirs_keys
                and len(theirs_keys) == len(mine_keys)
                and _identity(theirs) == identity
            ):
                pairs.extend(zip(mine_keys, theirs_keys))
                break
    unique = list(dict.fromkeys(pairs))
    return tuple(m for m, _ in unique), tuple(o for _, o in unique)


def _expand(
    dax: str, by_name: Mapping[str, Mapping[str, object]], others: set[str]
) -> str:
    """``dax`` with each bare ``[Name]`` whose DAX is one plain SUM over another fact written out."""
    out = dax
    for m in reversed(list(_BARE.finditer(dax))):
        target = by_name.get(m.group(1)) or by_name.get(m.group(1).strip())
        body = _dax_of(target or {}).strip()
        full = _SUM.fullmatch(body)
        if full is not None and _key(_table_of(full)) in others:
            out = out[: m.start()] + f"({body})" + out[m.end() :]
    return out


def _rewrite(
    dax: str,
    main: str,
    others: dict[str, str],
    infos: Mapping[str, TableInfo],
) -> tuple[str, dict[str, list[tuple[str, str]]]]:
    """``dax`` with each ``SUM(<other>[column])`` as ``SUM(<main>[part])``; the parts each other
    fact contributes, as (source column, its column). Raises ``Refused``."""
    parts: dict[str, list[tuple[str, str]]] = {}
    main_ref = main if _PLAIN.match(main) else "'" + main.replace("'", "''") + "'"

    def sub(match: re.Match) -> str:
        table_key = _key(_table_of(match))
        if table_key not in others:
            return str(match.group(0))
        fact = others[table_key]
        column = _physical(infos[fact], match.group(3).strip())
        if column is None:
            raise Refused(f"{fact} has no column {match.group(3).strip()}")
        part = PREFIX + to_snake_case(f"{fact}_{column}")
        chosen = parts.setdefault(fact, [])
        if (part, column) not in chosen:
            chosen.append((part, column))
        return f"SUM({main_ref}[{part}])"

    return _SUM.sub(sub, dax), parts


def _plan(
    row: Mapping[str, object],
    specs: Mapping[str, MetricViewSpec],
    infos: Mapping[str, TableInfo],
    by_name: Mapping[str, Mapping[str, object]],
    fact_keys: set[str],
) -> tuple[str, str, dict[str, list[tuple[str, str]]], list[_Other]]:
    """The main fact, the rewritten DAX, the parts and the keys of one measure. Raises ``Refused``."""
    dax = _dax_of(row)
    facts = facts_read(dax, by_name, fact_keys)
    if facts is None or len(facts) < 2:
        raise Refused("it does not read two facts the generator can see")
    homes = sorted(f for f in facts if f in specs)
    if not homes:
        raise Refused("none of its facts has a view")
    main = main_fact(dax, homes)
    others = {_key(f): f for f in facts if f != main}
    if any(f not in specs for f in others.values()):
        raise Refused("a fact it reads has no view")
    expanded = _expand(dax, by_name, set(others))
    rewritten, parts = _rewrite(expanded, main, others, infos)
    left = facts_read(rewritten, by_name, fact_keys)
    if left is None or left != {main}:
        extra = sorted((left or set()) - {main}) or sorted(others.values())
        raise Refused(
            f"it reads {', '.join(extra)} other than as a SUM of one of its columns"
        )
    found: list[_Other] = []
    for fact in sorted(parts):
        main_keys, other_keys = _shared_keys(specs[main], specs[fact])
        if not main_keys:
            raise Refused(
                f"it shares no join key with {main}, which holds its {fact} part"
            )
        found.append(_Other(fact, main_keys, other_keys, tuple(parts[fact])))
    return main, rewritten, parts, found


def _label(main: str, others: list[_Other]) -> str:
    """What differs, as the approximation's text (``approximations.CROSS_FACT_HEAD``).

    Each part is written on the first row of its key in the view, so a query's total is the
    sum of all parts (equal to Power BI, unless a filter removes a first row). A group of a query
    holds the part of the keys whose first row it has: a group is Power BI's only where it is the
    whole key set (grouped by the one key set every part shares, or the grand total)."""
    clauses = ", ".join(
        f"the part from {o.fact} is joined on {', '.join(o.main_keys)}" for o in others
    )
    sets = {frozenset(o.main_keys) for o in others}
    exact = "the grand total"
    if len(sets) == 1:
        exact += f" and a query grouped by {', '.join(others[0].main_keys)} alone"
    return (
        f"{clauses}, once per key of {main}: equal to Power BI at {exact}; in another "
        "grouping only the sum over the groups is Power BI's; keys that "
        f"{main} does not have are not included, and a filter on another column of {main} "
        "that removes a key's first row removes that key's part"
    )


def _source_builder(
    others: list[_Other], queries: Mapping[str, str]
) -> Callable[[str, Names], str]:
    """The source query: the main fact (``body``) with each other fact's part as a column."""

    def build(body: str, names: Names) -> str:
        select = [f"{_SOURCE}.*"]
        joins: list[str] = []
        for index, other in enumerate(others):
            alias = f"_kpt_{index}"
            key_names = [f"{_KEY}{index}_{j}" for j in range(len(other.main_keys))]
            sums = [
                f"SUM({_quote(column)}) AS {_quote(name)}"
                for name, column in other.columns
            ]
            keys_sql = ", ".join(
                f"{_quote(column)} AS {_quote(key)}"
                for column, key in zip(other.other_keys, key_names)
            )
            group_sql = ", ".join(_quote(column) for column in other.other_keys)
            rows = names.table(other.fact, queries[other.fact])
            joins.append(
                f"LEFT JOIN (\nSELECT {keys_sql}, {', '.join(sums)}\nFROM (\n{rows}\n) {_TABLE}"
                f"\nGROUP BY {group_sql}\n) {alias} ON "
                + " AND ".join(
                    f"{_SOURCE}.{_quote(m)} = {alias}.{_quote(k)}"
                    for m, k in zip(other.main_keys, key_names)
                )
            )
            partition = ", ".join(f"{_SOURCE}.{_quote(m)}" for m in other.main_keys)
            first = (
                f"ROW_NUMBER() OVER (PARTITION BY {partition} ORDER BY {partition}) = 1"
            )
            for name, _column in other.columns:
                select.append(
                    f"CASE WHEN {first} THEN {alias}.{_quote(name)} END AS {_quote(name)}"
                )
        return (
            "SELECT "
            + ", ".join(select)
            + f"\nFROM (\n{body}\n) {_SOURCE}\n"
            + "\n".join(joins)
        )

    return build


def _unwrap(term: str) -> str:
    """``term`` without the parentheses that wrap all of it: ``(SUM(a[x]))`` is ``SUM(a[x])``."""
    text = term.strip()
    while text.startswith("(") and text.endswith(")"):
        depth = 0
        for i, ch in enumerate(text):
            depth += (ch == "(") - (ch == ")")
            if depth == 0 and i < len(text) - 1:
                return text
        text = text[1:-1].strip()
    return text


def _terms(dax: str) -> list[tuple[str, str]] | None:
    """``dax`` split at its top-level ``+`` and ``-``: (sign, term) pairs, the first sign ``+``,
    each term unwrapped. None when there is no such split, or it starts with a sign."""
    text = dax.strip()
    out: list[tuple[str, str]] = []
    depth, start, sign, quote = 0, 0, "+", ""
    for i, ch in enumerate(text):
        if quote:
            quote = "" if ch == quote else quote
        elif ch in "'\"":
            quote = ch
        elif ch in "([{":
            depth += 1
        elif ch in ")]}":
            depth -= 1
        elif ch in "+-" and depth == 0:
            piece = text[start:i].strip()
            if not piece:
                return None
            out.append((sign, _unwrap(piece)))
            sign, start = ch, i + 1
    last = text[start:].strip()
    if not out or not last:
        return None
    return [*out, (sign, _unwrap(last))]


def _translated(
    row: Mapping[str, object], dax: str, main: str, translator: Translator
) -> TranslationResult:
    """``dax`` over the main fact. The translator's own answer when it has one; else, for a sum or
    difference of terms it translates one by one, their SQL joined the way DAX adds (a BLANK
    counts as 0, ``blank_as_zero_sums``), as the guard of the arithmetic (``rejection_reason``)
    accepts it. Raises ``Refused``."""
    whole = translator.translate({**dict(row), "dax_expression": dax}, main)
    if whole.sql_expr and whole.is_translatable:
        return whole
    terms = _terms(dax)
    if terms is None:
        raise Refused(whole.skip_reason or "its rewritten DAX is not translated")
    sql_parts: list[str] = []
    for sign, term in terms:
        found = translator.translate({**dict(row), "dax_expression": term}, main)
        if not found.sql_expr or not found.is_translatable:
            raise Refused(found.skip_reason or f"the part {term} is not translated")
        joined = f"({found.sql_expr})"
        sql_parts.append(joined if not sql_parts else f"{sign} {joined}")
    sql = blank_as_zero_sums(" ".join(sql_parts))
    bad = rejection_reason(dax, sql)
    if bad:
        raise Refused(bad)
    return TranslationResult(
        measure_name=whole.measure_name,
        original_name=whole.original_name,
        sql_expr=sql,
        is_translatable=True,
        skip_reason="",
        dax_expression=dax,
        confidence=whole.confidence,
        category=found.category,
    )


def _placeable(
    row: Mapping[str, object],
    specs: Mapping[str, MetricViewSpec],
    infos: Mapping[str, TableInfo],
    by_name: Mapping[str, Mapping[str, object]],
    fact_keys: set[str],
    translator: Translator,
) -> _Placed:
    """The measure's placement, or ``Refused`` with the reason."""
    main, rewritten, _parts, others = _plan(row, specs, infos, by_name, fact_keys)
    result = _translated(row, rewritten, main, translator)
    result.dax_expression = _dax_of(row)
    result.approximation = _label(main, others)
    return _Placed(main, dict(row), result, others)


def place(
    mapping: list[dict],
    specs: Mapping[str, MetricViewSpec],
    infos: Mapping[str, TableInfo],
    translator: Translator,
    config: Mapping[str, object] | None,
    limitations: dict,
    fact_query: Callable[[MetricViewSpec], str] = static_ranks.fact_query,
) -> list[str]:
    """Place each refused multi-fact measure that the rules can express on its main fact, as an
    approximation (see module). A measure that is not placed keeps its reason, with this pass's
    reason added. Returns the views whose measures changed."""
    if (
        not approximations.enabled(config)
        or approximations.round_scope(config) != "all"
    ):
        return []
    by_name = {
        str(r.get(k)): r
        for r in mapping
        for k in ("original_name", "measure_name")
        if r.get(k)
    }
    fact_keys = {k for k, info in infos.items() if info.is_fact}
    placed = {
        str(m.original_name or "")
        for spec in specs.values()
        for m in [*spec.measures, *spec.untranslatable]
    }
    accepted: list[_Placed] = []
    seen: set[str] = set()
    for row in mapping:
        name = _name(row)
        if not row.get(REASON_KEY) or not name or name in placed or name in seen:
            continue
        seen.add(name)
        try:
            accepted.append(
                _placeable(row, specs, infos, by_name, fact_keys, translator)
            )
        except Refused as refused:
            row[REASON_KEY] = (
                f"{row[REASON_KEY]}; not placed as an approximation: {refused}"
            )
    return _attach(accepted, specs, infos, limitations, fact_query)


def _attach(
    accepted: list[_Placed],
    specs: Mapping[str, MetricViewSpec],
    infos: Mapping[str, TableInfo],
    limitations: dict,
    fact_query: Callable[[MetricViewSpec], str],
) -> list[str]:
    """Add the placed measures to their main fact's view and its source (one wrap per view)."""
    by_main: dict[str, list[_Placed]] = {}
    for item in accepted:
        by_main.setdefault(item.main, []).append(item)
    changed: list[str] = []
    report: list[dict[str, object]] = []
    for main, items in sorted(by_main.items()):
        spec = specs[main]
        others: dict[str, _Other] = {}
        for item in items:
            for other in item.others:
                merged = others.get(other.fact)
                columns = dict.fromkeys(
                    [*(merged.columns if merged else ()), *other.columns]
                )
                main_keys = merged.main_keys if merged else other.main_keys
                other_keys = merged.other_keys if merged else other.other_keys
                others[other.fact] = _Other(
                    other.fact, main_keys, other_keys, tuple(columns)
                )
        queries = {f: fact_query(specs[f]) for f in others}
        wrap_fact_source(
            spec, _source_builder(list(others.values()), queries), fact_query
        )
        for other in others.values():
            spec.derived_source_columns.extend(
                n for n, _ in other.columns if n not in spec.derived_source_columns
            )
        for item in items:
            spec.measures.append(item.result)
            report.append(
                {
                    "view": main,
                    "measure": item.result.original_name,
                    "facts": [o.fact for o in item.others],
                    "keys": [list(o.main_keys) for o in item.others],
                }
            )
        changed.append(main)
    if report:
        limitations["cross_fact_parts"] = report
    return changed
