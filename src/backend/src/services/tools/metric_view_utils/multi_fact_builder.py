"""The parts of a multi-fact view (``multi_fact_views.py`` has the design): which measures
combine facts and into which groups, the merged joins, the copies of the facts' measures with
their fact tag, and the combining measures translated on the union. Pure apart from the
pipeline's own translation call (``_translate_group``).
"""

from __future__ import annotations

import hashlib
import logging
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING

from .data_classes import MetricViewSpec, TableInfo, TranslationResult
from .disconnected_totals import _Model as _TotalsModel
from .multi_fact_chains import Chain, chains
from .multi_fact_dimension_names import dimension_names
from .multi_fact_dimensions import conformed_dimensions, disconnected_tables
from .multi_fact_sql import (
    AggregateCall,
    aggregate_calls,
    alias_refs,
    bare_names,
    is_tagged,
    measure_refs,
    rename_alias,
    source_columns,
    tag_aggregates,
    tag_call,
)
from .multi_fact_totals import rewrite as _rewrite_totals
from .slicer_selection_rows import facts_read
from .utils import to_snake_case

if TYPE_CHECKING:
    from .pipeline import MetricViewPipeline

logger = logging.getLogger(__name__)

MODE_KEY = "multi_fact_views"
OFF = "off"
CONFORMED = "conformed"
MODES = (OFF, CONFORMED)
PREFIX = "multi_fact_"
#: The longest combined-view name (``view_key``); Unity Catalog allows 255 characters.
MAX_KEY = 100
#: Most facts one combined view unions. Each fact adds an arm to the union and its dimension
#: joins to the view, so a grouping chained through shared dimensions grew to 19 facts and 263
#: dimensions (177 healing removals, refused by the warehouse). A judgement, not a measured
#: warehouse limit.
MAX_FACTS_PER_VIEW = 8
#: Mapping-row key: why a measure over several facts got no multi-fact view.
REASON_KEY = "_multi_fact_reason"
_QUALIFIED = re.compile(r"(?:'([^']+)'|(?<![\w\]])([A-Za-z_][\w.]*))\s*\[")
_SOURCE_DOT = re.compile(r"(?<![\w.`])source\.", re.IGNORECASE)


def mode(config: Mapping[str, object] | None) -> str:
    """The option's value; an unknown value is ``off`` (logged)."""
    value = str((config or {}).get(MODE_KEY) or OFF).strip().lower()
    if value not in MODES:
        logger.warning("[MultiFact] unknown %s %r: off", MODE_KEY, value)
        return OFF
    return value


def enabled(config: Mapping[str, object] | None) -> bool:
    return mode(config) == CONFORMED


def _pbi_name(row: Mapping[str, object]) -> str:
    return str(row.get("original_name") or row.get("measure_name") or "")


def _dax(row: Mapping[str, object]) -> str:
    return str(row.get("dax_expression") or row.get("expression") or "")


def _on(join: Mapping[str, object]) -> str:
    return str(join.get("join_on") or join.get("on") or "")


def _nested(join: Mapping[str, object]) -> list[Mapping[str, object]]:
    """The joins hung off a join (a snowflake dimension)."""
    nested = join.get("joins")
    return (
        [j for j in nested if isinstance(j, Mapping)]
        if isinstance(nested, list)
        else []
    )


# ── Layout: the union's columns and joins ─────────────────────────────────


@dataclass
class _Join:
    """One join of the view: declared once, keyed by its own union column(s)."""

    alias: str
    join: dict  # the join as written (on rewritten to the key columns)
    keys: list[str]  # union key columns, in the order of the on clause
    own_keys: dict[str, list[str]] = field(default_factory=dict)  # fact -> own columns
    original: dict[str, str] = field(default_factory=dict)  # fact -> its alias there
    # fact -> the parent join its key is read through (a snowflake chain, multi_fact_chains)
    via: dict[str, str] = field(default_factory=dict)


@dataclass
class Layout:
    """What the emit step needs to rebuild the source from the facts' emitted views."""

    facts: list[str]
    joins: list[_Join]
    columns: dict[str, dict[str, str]]  # fact -> {union column: own column}
    order: list[str]  # union columns after the tag
    # disconnected tables' totals: column -> total (multi_fact_totals)
    totals: dict[str, dict[str, str]] = field(default_factory=dict)
    # fact -> {union column: the parent join its own column is read through}
    via: dict[str, dict[str, str]] = field(default_factory=dict)


def _identity(
    join: Mapping[str, object], names: Mapping[tuple[str, str], str] | None = None
) -> tuple[str, str, str]:
    """A join with its fact-side columns and its alias abstracted: two facts with the same
    identity join the same dimension table on the same dimension column (conformed). The
    table is the one ``names`` (``multi_fact_dimension_names``) gives the join, when it does.
    """
    alias = str(join.get("name") or "")
    table = (names or {}).get((alias, str(join.get("source") or "").lower()))
    if table is not None:
        join = {**join, "source": table}
    on = _on(join)
    count = iter(range(1000))
    template = re.sub(
        r"(?<![\w.`])source\.(?:`[^`]+`|\w+)",
        lambda _m: f"source.{{{next(count)}}}",
        on,
        flags=re.IGNORECASE,
    )
    template = rename_alias(template, alias, "{dim}") if alias else template
    nested = repr(
        sorted(
            (str(j.get("source")), rename_alias(_on(j), alias, "{dim}"))
            for j in _nested(join)
        )
    )
    return str(join.get("source") or "").lower(), template.lower(), nested


def _fact_keys_of(join: Mapping[str, object]) -> list[str]:
    on = _on(join)
    return [
        m.group(1) or m.group(2)
        for m in re.finditer(r"(?<![\w.`])source\.(?:`([^`]+)`|(\w+))", on, re.I)
    ]


def _adopt(
    raw: Mapping[str, object],
    fact: str,
    ident: tuple[str, str, str],
    joins: list[_Join],
    by_identity: dict[tuple[str, str, str], _Join],
    taken: set[str],
) -> _Join:
    """The view's join for a new identity: named after the alias, or after the fact too
    when that name is taken; its union key columns are ``kasal_<name>_key``."""
    alias = str(raw.get("name") or "")
    keys = _fact_keys_of(raw)
    final = alias if alias.lower() not in taken else f"{alias}_{_snake(fact)}"
    taken.add(final.lower())
    outs = [
        f"kasal_{final}_key" if len(keys) == 1 else f"kasal_{final}_key{i}"
        for i in range(len(keys))
    ]
    found = _Join(final, _rewrite_join(raw, alias, final, outs), outs)
    by_identity[ident] = found
    joins.append(found)
    return found


def _merge_joins(
    facts: list[str],
    specs: Mapping[str, MetricViewSpec],
    chain_map: Mapping[str, list[Chain]] | None = None,
    names: Mapping[tuple[str, str], str] | None = None,
) -> tuple[list[_Join], dict[str, dict[str, str]]]:
    """The view's joins (each identity once) and, per fact, its alias -> the view's alias.
    A fact that reaches a dimension through a snowflake chain joins it on the key it reads
    through the chain (``_Join.via``), after every direct join is merged."""
    joins: list[_Join] = []
    by_identity: dict[tuple[str, str, str], _Join] = {}
    renames: dict[str, dict[str, str]] = {f: {} for f in facts}
    taken: set[str] = set()
    for fact in facts:
        for raw in specs[fact].joins or []:
            alias = str(raw.get("name") or "")
            ident = _identity(raw, names)
            keys = _fact_keys_of(raw)
            if not alias or not keys:
                continue
            found = by_identity.get(ident) or _adopt(
                raw, fact, ident, joins, by_identity, taken
            )
            found.own_keys[fact] = keys
            found.original[fact] = alias
            renames[fact][alias] = found.alias
    for fact in facts:
        for chain in (chain_map or {}).get(fact, []):
            raw = chain.join()
            ident = _identity(raw, names)
            found = by_identity.get(ident) or _adopt(
                raw, fact, ident, joins, by_identity, taken
            )
            if fact in found.own_keys:
                continue  # the fact joins the dimension itself: that join is the key
            found.own_keys[fact] = [chain.key]
            found.via[fact] = chain.parent
    return joins, renames


def _rewrite_join(
    raw: Mapping[str, object], alias: str, final: str, outs: list[str]
) -> dict:
    count = iter(range(len(outs)))
    on = re.sub(
        r"(?<![\w.`])source\.(?:`[^`]+`|\w+)",
        lambda _m: f"source.{outs[next(count)]}",
        _on(raw),
        flags=re.IGNORECASE,
    )
    join = dict(raw)
    join.pop("on", None)
    join["name"] = final
    join["join_on"] = rename_alias(on, alias, final) if final != alias else on
    if final != alias and join.get("joins"):
        join["joins"] = [
            {**j, "join_on": rename_alias(_on(j), alias, final)} for j in _nested(join)
        ]
    return join


def _snake(name: str) -> str:
    return to_snake_case(name) or "fact"


def _renamed(text: str, renames: Mapping[str, str]) -> str:
    for old, new in renames.items():
        if old != new:
            text = rename_alias(text, old, new)
    return text


# ── The group's measures ───────────────────────────────────────────────────


@dataclass
class _Group:
    key: str
    facts: list[str]
    names: list[str]  # Power BI names of the combining measures
    rows: list[dict]
    disconnected: set[str] = field(default_factory=set)  # read as totals
    totals: dict[str, dict[str, str]] = field(default_factory=dict)  # column -> total
    total_refusals: dict[str, str] = field(default_factory=dict)  # measure -> reason


@dataclass
class _Copy:
    measure: TranslationResult
    facts: set[str]


def _fact_views(pipeline: MetricViewPipeline) -> set[str]:
    """The tables with a view of their own and a table to read, including the ones a measure
    promoted to a view. Some are dimensions (``multi_fact_dimensions``)."""
    return {
        k
        for k, spec in pipeline.all_specs.items()
        if k in pipeline.mquery_tables
        and spec.source_table
        and not k.startswith(PREFIX)
    }


@dataclass
class Roles:
    """What each table with a view is to the grouping (``multi_fact_dimensions``)."""

    facts: set[str]
    dimensions: dict[str, str]  # table -> why it is a dimension
    disconnected: set[str]  # related to nothing: its aggregates are totals


def table_roles(pipeline: MetricViewPipeline) -> Roles:
    """The facts the grouping reads, the tables with a view that are dimensions (a calendar
    with measures of its own) and the ones related to nothing."""
    views = _fact_views(pipeline)
    dims = conformed_dimensions(pipeline, views)
    relationships = list(getattr(pipeline, "_model_relationships", None) or []) + list(
        getattr(pipeline, "_inactive_rels", None) or []
    )
    alone = disconnected_tables(relationships, views - set(dims))
    return Roles(views - set(dims) - alone, dims, alone)


def _translated_names(specs: Mapping[str, MetricViewSpec]) -> set[str]:
    return {
        str(m.original_name)
        for spec in specs.values()
        for m in spec.measures
        if m.sql_expr and m.original_name
    }


def _by_name(mapping: list[dict]) -> dict[str, dict]:
    rows: dict[str, dict] = {}
    for row in mapping:
        for key in ("measure_name", "original_name"):
            if row.get(key):
                rows.setdefault(str(row[key]), row)
    return rows


def _join_identities(
    spec: MetricViewSpec, names: Mapping[tuple[str, str], str] | None = None
) -> set[tuple[str, str, str]]:
    return {_identity(j, names) for j in spec.joins or [] if _fact_keys_of(j)}


def _candidates(
    pipeline: MetricViewPipeline, facts: set[str]
) -> dict[str, tuple[dict, set[str]]]:
    """Power BI name -> (row, facts) of each measure over several facts no view translates."""
    by_name = _by_name(pipeline.mapping)
    placed = _translated_names(pipeline.all_specs)
    out: dict[str, tuple[dict, set[str]]] = {}
    for row in pipeline.mapping:
        name = _pbi_name(row)
        if (
            not name
            or name in placed
            or name in out
            or row.get("_prior_year_helper_of")
        ):
            continue
        read = facts_read(_dax(row), by_name, facts)
        if read is not None and len(read) >= 2:
            out[name] = (row, set(read))
    return out


def _same_table_other_key(
    read: set[str], identities: Mapping[str, set[tuple[str, str, str]]]
) -> str:
    """Why facts that all join one dimension table are still not conformed by it: they
    join it on different columns (one on its date, one on its period)."""
    tables = set.intersection(*({i[0] for i in identities[f]} for f in read))
    tables.discard("")
    if not tables:
        return ""
    return (
        f"; they all join {', '.join(sorted(tables))}, but on different columns of it, "
        "and a combined view has one key per join"
    )


def view_key(facts: Sequence[str]) -> str:
    """The combined view's name: ``multi_fact_<fact>_<fact>…`` while that is at most
    ``MAX_KEY`` characters, else ``multi_fact_<first fact>_<n>_facts_<hash>``, the hash of
    the sorted fact names (the same facts give the same name in every run; the view's
    comment lists them all). Twelve facts' names joined were 282 characters: more than
    Unity Catalog allows for a name (255) and more than a file name may have."""
    snakes = [_snake(f) for f in sorted(facts)]
    joined = PREFIX + "_".join(snakes)
    if len(joined) <= MAX_KEY:
        return joined
    digest = hashlib.sha256("\n".join(sorted(facts)).encode("utf-8")).hexdigest()[:8]
    tail = f"_{len(snakes)}_facts_{digest}"
    first = snakes[0][: MAX_KEY - len(PREFIX) - len(tail)].rstrip("_") or "fact"
    return f"{PREFIX}{first}{tail}"


def _groups(
    pipeline: MetricViewPipeline, facts: set[str]
) -> tuple[list[_Group], dict[str, str]]:
    """The groups of facts the combining measures connect, and the measures refused (no
    conformed dimension)."""
    table_names = dimension_names(pipeline)
    identities = {
        f: _join_identities(pipeline.all_specs[f], table_names) for f in facts
    }
    # A dimension a fact reaches through a snowflake chain is one it joins (multi_fact_chains).
    for fact, found in chains(pipeline, sorted(facts)).items():
        identities[fact] |= {_identity(chain.join(), table_names) for chain in found}
    parent = {f: f for f in facts}

    def find(f: str) -> str:
        while parent[f] != f:
            parent[f] = parent[parent[f]]
            f = parent[f]
        return f

    accepted: dict[str, tuple[dict, set[str]]] = {}
    refused: dict[str, str] = {}
    for name, (row, read) in sorted(_candidates(pipeline, facts).items()):
        shared = set.intersection(*(identities[f] for f in read))
        if not shared:
            alone = sorted(f for f in read if not identities[f])
            refused[name] = (
                f"multi-fact view: the facts it reads ({', '.join(sorted(read))}) share no "
                "conformed dimension (no dimension table that every one of them joins on "
                "the same column), so no grouping of a combined view filters them alike"
                + (f"; {', '.join(alone)} joins no dimension table" if alone else "")
                + _same_table_other_key(read, identities)
            )
            row[REASON_KEY] = refused[name]
            continue
        accepted[name] = (row, read)
        first, *rest = sorted(read)
        for other in rest:
            parent[find(other)] = find(first)
    members: dict[str, list[str]] = {}
    for name, (_row, read) in accepted.items():
        members.setdefault(find(next(iter(read))), []).append(name)
    groups: list[_Group] = []
    for names in members.values():
        group_facts = sorted(set().union(*(accepted[n][1] for n in names)))
        by_facts: dict[tuple[str, ...], list[str]] = {tuple(group_facts): names}
        if len(group_facts) > MAX_FACTS_PER_VIEW:
            # Chained measures can connect more facts than a view holds: each measure gets a view
            # over the facts it reads (same facts, one view); one reading too many is refused.
            by_facts = {}
            for name in names:
                row, read = accepted[name]
                if len(read) > MAX_FACTS_PER_VIEW:
                    refused[name] = row[REASON_KEY] = (
                        f"multi-fact view: the measure reads {len(read)} facts "
                        f"({', '.join(sorted(read))}), more than a combined view holds "
                        f"({MAX_FACTS_PER_VIEW})"
                    )
                    continue
                by_facts.setdefault(tuple(sorted(read)), []).append(name)
        for fact_names, sub in by_facts.items():
            sub = sorted(sub)
            groups.append(
                _Group(
                    view_key(fact_names),
                    list(fact_names),
                    sub,
                    [accepted[n][0] for n in sub],
                )
            )
    return sorted(groups, key=lambda g: g.key), refused


def _rewrite_qualifiers(dax: str, facts: list[str], key: str) -> str:
    """The DAX with each ``Fact[col]`` of the group read as ``'<key>'[col]``."""
    lowered = {f.lower() for f in facts}

    def sub(m: re.Match[str]) -> str:
        table = m.group(1) or m.group(2)
        if table.lower() not in lowered:
            return m.group(0)
        return f"{key}["

    return _QUALIFIED.sub(sub, dax)


def _closure_rows(
    rows: Sequence[Mapping[str, object]], by_name: Mapping[str, dict]
) -> list[dict]:
    """The rows and every measure they reference, transitively (by ``[Name]``)."""
    out: list[dict] = []
    seen: set[str] = set()
    queue = list(rows)
    while queue:
        row = queue.pop(0)
        name = _pbi_name(row)
        if name in seen:
            continue
        seen.add(name)
        out.append(dict(row))
        for ref in re.findall(r"(?<!['\w])\[([^\]]+)\]", _dax(row)):
            ref_row = by_name.get(ref)
            if ref_row is not None and _pbi_name(ref_row) not in seen:
                queue.append(ref_row)
    return out


def _known_columns(pipeline: MetricViewPipeline, fact: str) -> dict[str, str]:
    """lower -> own spelling of the fact's columns, as far as the input says."""
    spec = pipeline.all_specs[fact]
    names: list[str] = list(spec.fact_columns or []) + list(
        spec.derived_source_columns or []
    )
    info = pipeline.mquery_tables.get(fact)
    if info is not None:
        names += list(info.group_by_columns or [])
        for agg in info.aggregate_columns or []:
            names += [str(agg.get("source_col") or ""), str(agg.get("name") or "")]
        names += [
            str(c.get("name") or "")
            for c in info.calculated_columns or []
            if isinstance(c, dict)
        ]
    names += list((pipeline.source_columns or {}).get(fact) or [])
    return {n.lower(): n for n in names if n}


def _union_info(key: str, known: Mapping[str, Mapping[str, str]]) -> TableInfo:
    cols: dict[str, str] = {}
    for fact_cols in known.values():
        for low, own in fact_cols.items():
            cols.setdefault(low, own)
    return TableInfo(
        table_name=key,
        source_table=key,
        aggregate_columns=[],
        group_by_columns=sorted(cols.values()),
        calculated_columns=[],
        is_fact=True,
        full_sql="",
    )


_DIM_EXPR = re.compile(r"^\s*`?([A-Za-z_]\w*)`?\.`?(\w+)`?\s*$")


def _conformed_columns(
    specs: Mapping[str, MetricViewSpec],
    renames: Mapping[str, Mapping[str, str]],
    conformed: set[str],
) -> dict[str, str]:
    """lower column -> the conformed join alias whose table has it, from the facts' plain
    dimensions (``month: calendar.month``); a column two such joins have is left out."""
    seen: dict[str, set[str]] = {}
    for fact, spec in specs.items():
        for dim in spec.dimensions:
            m = _DIM_EXPR.match(_renamed(str(dim.get("expr") or ""), renames[fact]))
            if m and m.group(1) in conformed:
                seen.setdefault(m.group(2).lower(), set()).add(m.group(1))
    return {col: next(iter(a)) for col, a in seen.items() if len(a) == 1}


class _Refusal(Exception):
    """A measure of the view that cannot be placed exactly; the message is the reason."""


def _columns_read(text: str, known: Mapping[str, str]) -> dict[str, str]:
    """The columns ``text`` reads (``source.<col>`` and bare names the fact has), lower
    case -> the fact's own spelling."""
    cols = {c.lower(): known.get(c.lower(), c) for c in source_columns(text)}
    for bare in bare_names(_SOURCE_DOT.sub(" ", text)) & set(known):
        cols.setdefault(bare, known[bare])
    return cols


class _Builder:
    """Builds one group's view: copies, combining measures, dimensions, the union."""

    def __init__(self, pipeline: MetricViewPipeline, group: _Group) -> None:
        self.p = pipeline
        self.g = group
        self.specs = {f: pipeline.all_specs[f] for f in group.facts}
        self.known = {f: _known_columns(pipeline, f) for f in group.facts}
        self.joins, self.renames = _merge_joins(
            group.facts,
            self.specs,
            chains(pipeline, group.facts),
            dimension_names(pipeline),
        )
        self.joiners = {j.alias: set(j.own_keys) for j in self.joins}
        self.used: dict[str, dict[str, str]] = {f: {} for f in group.facts}
        self.copies: dict[str, _Copy] = {}
        self.dim_renames: dict[str, dict[str, str]] = {f: {} for f in group.facts}
        # measure -> the conformed joins an untagged aggregate of it reads
        self.dimension_aggregates: dict[str, set[str]] = {}
        # measures with an aggregate over a disconnected table's total (multi_fact_totals)
        self.total_readers: set[str] = set()
        self.conformed = {
            a for a, facts in self.joiners.items() if facts >= set(group.facts)
        }
        self.dim_columns = _conformed_columns(self.specs, self.renames, self.conformed)

    # Measures copied from the facts' views.
    def _on_fact(
        self, name: str, prefer: str | None
    ) -> list[tuple[str, TranslationResult]]:
        found = [
            (f, m)
            for f in self.g.facts
            for m in self.specs[f].measures
            if m.measure_name == name and m.sql_expr
        ]
        if prefer is not None and any(f == prefer for f, _ in found):
            return [(f, m) for f, m in found if f == prefer][:1]
        return found

    def copy(
        self, name: str, prefer: str | None, processed: Mapping[str, TranslationResult]
    ) -> None:
        """Place measure ``name`` (a ``MEASURE()`` reference) on the view, with its own
        references; raises ``_Refusal`` when it is not one fact's measure."""
        if name in self.copies:
            return
        found = self._on_fact(name, prefer)
        firsts = {f: m for f, m in reversed(found)}
        if len(firsts) > 1:
            raise _Refusal(
                f"it reads {name}, a measure the views of {', '.join(sorted(firsts))} "
                "each define, so which fact it means is not known"
            )
        if firsts:
            fact, measure = next(iter(firsts.items()))
            sql = _renamed(str(measure.sql_expr), self.renames[fact])
            self.used[fact].update(_columns_read(sql, self.known[fact]))
            copied = replace(measure, sql_expr=tag_aggregates(sql, fact))
            self.copies[name] = _Copy(copied, {fact})
            for ref in measure_refs(sql):
                self.copy(ref, fact, processed)
            return
        other = processed.get(name)
        if other is None or not other.sql_expr:
            raise _Refusal(f"it reads {name}, which no view of its facts translates")
        self.copies[name] = _Copy(other, set())
        self.place(other, processed)

    def place(
        self, measure: TranslationResult, processed: Mapping[str, TranslationResult]
    ) -> None:
        """Tag the aggregates a measure translated on the union writes itself, by the fact
        whose columns each reads, and place what it references."""
        sql = str(measure.sql_expr)
        facts: set[str] = set()
        for call in reversed(aggregate_calls(sql)):
            text = call.text(sql)
            if is_tagged(text):
                continue
            on_dims = self._dimension_call(text)
            if (
                on_dims is not None
            ):  # a conformed dimension's columns: every fact's rows
                self.dimension_aggregates.setdefault(
                    measure.measure_name, set()
                ).update(alias_refs(on_dims) & self.conformed)
                sql = sql[: call.start] + on_dims + sql[call.start + len(text) :]
                continue
            if self._reads_totals(text):  # a disconnected table's total: every row
                self.total_readers.add(measure.measure_name)
                continue
            fact = self._owner(text)
            sql, call = self._rebind(sql, call, fact)
            self.used[fact].update(_columns_read(call.text(sql), self.known[fact]))
            facts.add(fact)
            sql = tag_call(sql, call, fact)
        measure.sql_expr = sql
        for ref in measure_refs(sql):
            self.copy(ref, None, processed)
            facts |= self.copies[ref].facts
            if self.dimension_aggregates.get(ref):
                self.dimension_aggregates.setdefault(
                    measure.measure_name, set()
                ).update(self.dimension_aggregates[ref])
        entry = self.copies.get(measure.measure_name)
        if entry is not None:
            entry.facts = facts

    def _reads_totals(self, text: str) -> bool:
        """Whether the aggregate reads only total columns (``multi_fact_totals``)."""
        cols = {c.lower() for c in source_columns(text)}
        totals = {n.lower() for n in self.g.totals}
        bare = bare_names(_SOURCE_DOT.sub(" ", text)) & set().union(
            *self.known.values()
        )
        return bool(cols) and cols <= totals and not bare and not alias_refs(text)

    def _dimension_call(self, text: str) -> str | None:
        """The aggregate ``text`` reading its dimension columns through their joins, when it
        reads only columns of dimensions every fact of the group joins (``MAX(calendar.month)``,
        or ``MAX(source.month)`` where no fact has ``month`` and the calendar join does): it
        then aggregates every arm's rows. None for any other aggregate."""
        known = set().union(*self.known.values())
        cols = {c.lower() for c in source_columns(text)}
        bare = bare_names(_SOURCE_DOT.sub(" ", text)) & known
        aliases = alias_refs(text) & set(self.joiners)
        if bare or (alias_refs(text) - aliases) or not (cols or aliases):
            return None
        if not aliases <= self.conformed or any(
            c in known or c not in self.dim_columns for c in cols
        ):
            return None

        def via_join(m: re.Match[str]) -> str:
            col = (m.group(1) or m.group(2)).lower()
            return f"{self.dim_columns[col]}.{m.group(1) or m.group(2)}"

        return re.sub(
            r"(?<![\w.`])source\.(?:`([^`]+)`|(\w+))", via_join, text, flags=re.I
        )

    def _alias_for(self, alias: str, fact: str) -> str | None:
        """The union alias ``fact`` reads the dimension ``alias`` through: ``alias`` when the
        fact joins it, else the fact's own join of the same dimension table (its key is cast
        differently, so it is a separate union join), else None."""
        if alias not in self.joiners or fact in self.joiners[alias]:
            return alias
        table = next(
            (
                str(j.join.get("source") or "").lower()
                for j in self.joins
                if j.alias == alias
            ),
            "",
        )
        for join in self.joins:
            if fact in self.joiners.get(join.alias, set()) and (
                str(join.join.get("source") or "").lower() == table
            ):
                return join.alias
        return None

    def _rebind(
        self, sql: str, call: AggregateCall, fact: str
    ) -> tuple[str, AggregateCall]:
        """``sql`` with the dimension aliases the aggregate reads re-pointed to the ones
        ``fact`` joins (``_alias_for``), and the call at its new place in the text."""
        text = call.text(sql)
        moved = text
        for alias in alias_refs(text) & set(self.joiners):
            target = self._alias_for(alias, fact)
            if target is not None and target != alias:
                moved = rename_alias(moved, alias, target)
        if moved == text:
            return sql, call
        sql = sql[: call.start] + moved + sql[call.start + len(text) :]
        return sql, next(c for c in aggregate_calls(sql) if c.start == call.start)

    def _owner(self, text: str) -> str:
        cols = {c.lower() for c in source_columns(text)}
        bare = bare_names(_SOURCE_DOT.sub(" ", text))
        candidates = set(self.g.facts)
        for col in cols:
            candidates = {f for f in candidates if col in self.known[f]}
        cols |= {b for b in bare if any(b in self.known[f] for f in self.g.facts)}
        for col in cols:
            candidates = {f for f in candidates if col in self.known[f]}
        refs = [a for a in alias_refs(text) if a in self.joiners]
        candidates = {
            f
            for f in candidates
            if all(self._alias_for(a, f) is not None for a in refs)
        }
        if not cols and not (alias_refs(text) & set(self.joiners)):
            raise _Refusal(
                f"its aggregate {text[:60]!r} reads no fact column, so which fact's rows it "
                "aggregates is not known on a combined view"
            )
        if len(candidates) != 1:
            which = ", ".join(sorted(candidates)) or "none of its facts"
            raise _Refusal(
                f"its aggregate {text[:60]!r} reads columns of {which}; one aggregate must "
                "read one fact"
            )
        return next(iter(candidates))


def _translate_group(
    pipeline: MetricViewPipeline, group: _Group, joins: list[dict]
) -> MetricViewSpec:
    """The group's combining measures translated on the union by the normal path."""
    by_name = _by_name(pipeline.mapping)
    rows = _closure_rows(group.rows, by_name)
    totals_model = _TotalsModel(
        pipeline.mapping, pipeline.mquery_tables, pipeline._model_relationships
    )
    for row in rows:
        dax = _rewrite_qualifiers(_dax(row), group.facts, group.key)
        if group.disconnected:
            dax, totals, refused = _rewrite_totals(
                dax, group.disconnected, totals_model, group.key
            )
            group.totals.update({t.name: t.as_dict() for t in totals})
            if refused:
                group.total_refusals[_pbi_name(row)] = refused
        row["dax_expression"] = dax
        row["proposed_allocation"] = group.key
    known = {f: _known_columns(pipeline, f) for f in group.facts}
    if group.totals:
        known = {**known, "": {n.lower(): n for n in group.totals}}
    pipeline._enrichment_joins[group.key] = joins
    pipeline.multi_fact_groups[group.key] = list(group.facts)
    try:
        return pipeline._process_table(group.key, _union_info(group.key, known), rows)
    finally:
        pipeline._enrichment_joins.pop(group.key, None)
