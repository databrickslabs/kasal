"""Families: how the measures of one view are grouped into LLM calls.

``translate_batch_with_llm`` is called per view (one fact). Its measures used to be cut into
fixed-size chunks in topological order, so a measure and the measure it reads could share a call
(the reader then saw no translation to reference), and one call could mix unrelated measures,
whose filters the model sometimes carried from one answer to the next (``llm_batch_filter_check``).

A family is a set of measures sent in one call:

* **dependency-first**: a measure's level is 0 when it reads no other measure still to be
  translated here, else one more than the deepest such measure. Levels go in order, so every
  measure a family reads is translated (or declined) before the family is sent, and the prompt can
  list its ``MEASURE()`` name;
* **by what it reads**: within a level, measures reading no fact (constants, parameters, a
  calendar) go first, then measures of this view's fact only, then measures that also read another
  fact of the model (``KnownNames.other_facts``);
* **split at shared base measures**: measures that read the same base measures are one family; a
  base measure read by more measures than one call holds (the cap) does not join them, or one
  popular base would pull every measure into a single family;
* **capped**: at most ``cap`` measures and ``dax_budget`` characters of DAX per call; a larger
  family is split.

``family_references`` chooses the ``MEASURE()`` names the prompt lists for one family: every
translated measure the family reads first, then the others up to the cap (the old list was the first
50 names in alphabetical order, so a measure read by the family could be missing from it).

Pure functions: no I/O.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping

from .data_classes import TranslationResult

_BARE_REF = re.compile(r"(?<![\w'\]\)])\[([^\]]+)\]")
_TABLE_READ = re.compile(r"(?:'([^']+)'|\b([A-Za-z_][\w]*))\s*(?=\[)")
_TABLE_ARG = re.compile(
    r"\b(?:COUNTROWS|FILTER|SUMX|AVERAGEX|MINX|MAXX|COUNTX|ALL|VALUES|RELATEDTABLE)\s*\(\s*"
    r"(?:'([^']+)'|([A-Za-z_][\w]*))\s*[,)]",
    re.IGNORECASE,
)
#: Characters of DAX per call: about 3,000 tokens of measures, beside the context.
DAX_BUDGET = 12_000
#: MEASURE() names listed per call.
REFERENCE_CAP = 50


def _key(name: str) -> str:
    return name.strip().lower()


def reads(dax: str | None) -> set[str]:
    """The lower-case names of the measures the DAX reads (``[Name]``)."""
    return {_key(r) for r in _BARE_REF.findall(dax or "")}


def tables_read(dax: str | None) -> set[str]:
    """The lower-case names of the tables the DAX names (``T[c]``, ``COUNTROWS(T)``, ...)."""
    text = dax or ""
    out = {_key(a or b) for a, b in _TABLE_READ.findall(text) if (a or b)}
    out |= {_key(a or b) for a, b in _TABLE_ARG.findall(text) if (a or b)}
    return out


def fact_tier(dax: str | None, table_key: str, other_facts: Iterable[str]) -> int:
    """0: reads no fact; 1: reads this view's fact only; 2: also reads another fact."""
    tables = tables_read(dax)
    others = {_key(f) for f in other_facts}
    if tables & others:
        return 2
    return 1 if _key(table_key) in tables else 0


def levels(measures: list[TranslationResult]) -> dict[str, int]:
    """Each measure's dependency level among ``measures`` (lower-case name -> level); a cycle is
    cut where it is found."""
    by_key = {_key(m.original_name): m for m in measures}
    deps = {k: reads(m.dax_expression) & set(by_key) - {k} for k, m in by_key.items()}
    level: dict[str, int] = {}

    def visit(key: str, path: frozenset[str]) -> int:
        if key in level:
            return level[key]
        # Sorted: where a cycle is cut depends on the order visited, and a set's order
        # depends on the process's string-hash seed.
        inner = [visit(d, path | {key}) for d in sorted(deps[key]) if d not in path]
        level[key] = 1 + max(inner) if inner else 0
        return level[key]

    for key in by_key:
        visit(key, frozenset())
    return level


def _clusters(
    group: list[TranslationResult], cap: int
) -> list[list[TranslationResult]]:
    """Measures reading the same base measures, in input order; a base read by more than
    ``cap`` measures joins nothing."""
    readers: dict[str, int] = {}
    for m in group:
        for ref in reads(m.dax_expression):
            readers[ref] = readers.get(ref, 0) + 1
    parent = list(range(len(group)))

    def find(i: int) -> int:
        while parent[i] != i:
            parent[i] = parent[parent[i]]
            i = parent[i]
        return i

    first: dict[str, int] = {}
    for i, m in enumerate(group):
        for ref in sorted(reads(m.dax_expression)):
            if readers[ref] > cap:
                continue
            if ref in first:
                parent[find(i)] = find(first[ref])
            else:
                first[ref] = i
    order: dict[int, list[TranslationResult]] = {}
    for i, m in enumerate(group):
        order.setdefault(find(i), []).append(m)
    return list(order.values())


def build_families(
    measures: list[TranslationResult],
    table_key: str,
    other_facts: Iterable[str] = (),
    cap: int = 12,
    dax_budget: int = DAX_BUDGET,
) -> list[list[TranslationResult]]:
    """The calls for ``measures`` (module docstring), in the order they are sent. Input order
    (the caller's topological order) is kept within a family."""
    cap = max(cap, 1)
    others = list(other_facts)
    level = levels(measures)
    groups: dict[tuple[int, int], list[TranslationResult]] = {}
    for m in measures:
        tier = fact_tier(m.dax_expression, table_key, others)
        groups.setdefault((level[_key(m.original_name)], tier), []).append(m)
    families: list[list[TranslationResult]] = []
    for slot in sorted(groups):
        current: list[TranslationResult] = []
        size = 0
        for cluster in _clusters(groups[slot], cap):
            for m in cluster:
                length = len(m.dax_expression or "")
                if current and (len(current) >= cap or size + length > dax_budget):
                    families.append(current)
                    current, size = [], 0
                current.append(m)
                size += length
        if current:
            families.append(current)
    return families


def family_references(
    family: list[TranslationResult],
    base_names: set[str],
    original_to_snake: Mapping[str, str],
    measure_dax: Mapping[str, str] | None = None,
    cap: int = REFERENCE_CAP,
) -> tuple[list[str], list[str]]:
    """(``MEASURE()`` names to list, Power BI names the family reads that have no translation).

    The names the family reads come first (and are never cut), then the measures those read, then
    the rest of ``base_names`` in alphabetical order up to ``cap``. A read measure is matched to
    ``base_names`` through ``original_to_snake``, else by its letters (a rule-translated base
    measure may be in ``base_names`` only). It is reported as untranslated only when it is a
    measure of this view (``measure_dax``) with no match: what is not known is not claimed.
    """
    snake_of = {_key(k): v for k, v in original_to_snake.items()}
    by_letters = {re.sub(r"[^0-9a-z]", "", n.lower()): n for n in sorted(base_names)}
    dax_of = {_key(k): v for k, v in (measure_dax or {}).items()}
    own = {_key(m.original_name) for m in family}

    def translated(ref: str) -> str | None:
        snake = snake_of.get(ref)
        if snake and snake in base_names:
            return snake
        return by_letters.get(re.sub(r"[^0-9a-z]", "", ref))

    wanted: list[str] = []
    missing: list[str] = []
    for m in family:
        for ref in sorted(reads(m.dax_expression) - own):
            snake = translated(ref)
            if snake:
                if snake not in wanted:
                    wanted.append(snake)
            elif ref in dax_of and ref not in missing:
                missing.append(ref)
    pbi_of = {v: k for k, v in snake_of.items()}
    second = [
        name
        for snake in wanted
        for r in sorted(reads(dax_of.get(pbi_of.get(snake, ""), "")))
        if (name := translated(r))
    ]
    listed = list(dict.fromkeys([*wanted, *second]))
    for name in sorted(base_names):
        if len(listed) >= max(cap, len(wanted)):
            break
        if name not in listed:
            listed.append(name)
    return listed, missing
