"""Power BI tables that share one join alias.

The config generator names a dimension's join after its table with the prefix stripped
(``relationship_config``), so ``C_Dim_Plant`` and ``Dim_Plant`` both get the alias
``dim_plant``. A metric view joins an alias once, so two things go wrong when nothing tells the
tables apart:

* the dimensions of the join are taken from whichever table comes first in ``join_key_map``,
  not from the table the join reads (a view joined to ``Dim_Plant`` got ``plant_desc``, a
  column only ``C_Dim_Plant`` has, and failed on deploy with FIELD_NOT_FOUND);
* in read mode the join is bound to one table's source view while an expression reads a
  column only the other table's view has.

``join_table`` names the table a join reads. ``split_shared_alias`` gives a column that only
the other table has a join of its own (the same ON clause, over that table's view), or, when
that table has no view or not the join's key, names the column so the report says why it
will not resolve.

Pure functions: no I/O.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field, replace

from .data_classes import MetricViewSpec
from .join_alias_collisions import rename_alias
from .utils import to_snake_case

_ON_COLUMN = r"\b{alias}\.`?(\w+)`?"


def tables_by_alias(join_key_map: Mapping[str, object] | None) -> dict[str, list[str]]:
    """``{alias (lower case): [PBI tables]}`` in ``join_key_map`` order."""
    out: dict[str, list[str]] = {}
    for table, raw in (join_key_map or {}).items():
        alias = str(raw.get("alias") or "") if isinstance(raw, Mapping) else ""
        if alias:
            out.setdefault(alias.lower(), []).append(str(table))
    return out


def _normalized(name: str) -> str:
    parts = [p.strip().strip("`").lower() for p in str(name or "").split(".")]
    return ".".join(p for p in parts if p)


def join_table(
    join: Mapping[str, object],
    join_key_map: Mapping[str, object] | None,
    raw_sources: Mapping[str, str] | None = None,
) -> str | None:
    """The ``join_key_map`` table a join reads, or ``None`` when its alias is in no entry.

    One table with the alias is that table. With several, the join says which: its
    ``_pbi_table``, else the table its source is named after (the config generator's
    placeholder ``<catalog>.<schema>.<snake of the table>``), else the one table whose raw
    source is the join's source. When none of these tells them apart the first table of the
    map is returned, as before.
    """
    candidates = tables_by_alias(join_key_map).get(str(join.get("name") or "").lower())
    if not candidates:
        return None
    if len(candidates) == 1:
        return candidates[0]
    pinned = str(join.get("_pbi_table") or "")
    if pinned in candidates:
        return pinned
    source = _normalized(str(join.get("source") or ""))
    if source and "(" not in source and not any(ch.isspace() for ch in source):
        leaf = source.rsplit(".", 1)[-1]
        named = [t for t in candidates if to_snake_case(t).lower() == leaf]
        if len(named) == 1:
            return named[0]
        raw = [
            t
            for t in candidates
            if _normalized((raw_sources or {}).get(t, "")) == source
        ]
        if len(raw) == 1:
            return raw[0]
    return candidates[0]


@dataclass
class AliasSplit:
    """What ``split_shared_alias`` did to one metric view."""

    #: ``{new alias: PBI table}`` of the joins it added.
    added: dict[str, str] = field(default_factory=dict)
    #: ``alias.column`` reads it could not give a join, with the reason.
    unresolved: dict[str, str] = field(default_factory=dict)


def _reads(text: str, alias: str) -> set[str]:
    pattern = re.compile(_ON_COLUMN.format(alias=re.escape(alias)), re.IGNORECASE)
    return {c.lower() for c in pattern.findall(text or "")}


def _free_alias(base: str, taken: set[str]) -> str:
    candidate, n = base, 2
    while candidate.lower() in taken:
        candidate, n = f"{base}_{n}", n + 1
    return candidate


def _rewrite_columns(text: str, alias: str, new: str, columns: set[str]) -> str:
    """``alias.<col>`` rewritten to ``new.<col>`` for the columns given; the rest unchanged."""
    if not text:
        return text
    pattern = re.compile(
        rf"(?<![\w.`])(`?){re.escape(alias)}\1\.(`?)(\w+)\2", re.IGNORECASE
    )

    def swap(match: re.Match[str]) -> str:
        if match.group(3).lower() not in columns:
            return match.group(0)
        return rename_alias(match.group(0), alias, new)

    return pattern.sub(swap, text)


def split_shared_alias(
    spec: MetricViewSpec,
    joins: list[dict],
    alias: str,
    target: str,
    candidates: Mapping[str, frozenset[str]],
    views: Mapping[str, str],
) -> tuple[MetricViewSpec, list[dict], AliasSplit]:
    """Give the columns of ``alias`` that only another table has a join of their own.

    ``target`` is the table the join over ``alias`` reads; ``candidates`` maps each table that
    shares the alias to its columns (lower case). A column a measure or dimension reads through
    the alias that ``target`` lacks and exactly one other candidate has is read through a new
    join to that candidate's view, named after the table, with the same ON clause; the join is
    added only when the candidate has the column the ON clause reads. Otherwise the read is
    named in ``unresolved`` with the reason. Returns the spec, its joins and what was done.
    """
    split = AliasSplit()
    have = candidates.get(target)
    join = next((j for j in joins if str(j.get("name")) == alias), None)
    if have is None or join is None:
        return spec, joins, split
    texts = [str(m.sql_expr or "") for m in spec.measures]
    texts += [str(d.get("expr") or "") for d in spec.dimensions]
    missing = set().union(*(_reads(t, alias) for t in texts)) - have
    if not missing:
        return spec, joins, split
    on = str(join.get("on") or join.get("join_on") or "")
    on_columns = _reads(on, alias)
    taken = {str(j.get("name") or "").lower() for j in joins}
    taken |= {str(d.get("name") or "").lower() for d in spec.dimensions}
    taken |= {"source"}
    moved: dict[str, tuple[str, set[str]]] = {}
    for column in sorted(missing):
        owners = [t for t, cols in candidates.items() if t != target and column in cols]
        if len(owners) != 1:
            split.unresolved[f"{alias}.{column}"] = (
                f"`{target}` (the table the join `{alias}` reads) has no column {column}"
                + (
                    "; no other table of the alias has it"
                    if not owners
                    else f"; several tables of the alias have it ({', '.join(owners)})"
                )
            )
            continue
        owner = owners[0]
        if owner not in views or not on_columns <= candidates[owner]:
            why = (
                "has no source-layer view"
                if owner not in views
                else f"lacks the join key ({', '.join(sorted(on_columns))})"
            )
            split.unresolved[f"{alias}.{column}"] = (
                f"only `{owner}` has {column}, and it {why}"
            )
            continue
        if owner not in {t for t, _ in moved.values()}:
            new = _free_alias(to_snake_case(owner), taken)
            taken.add(new.lower())
            moved[new] = (owner, set())
        new = next(a for a, (t, _) in moved.items() if t == owner)
        moved[new][1].add(column)
    if not moved:
        return spec, joins, split
    out_joins = list(joins)
    dimensions = [dict(d) for d in spec.dimensions]
    measures = list(spec.measures)
    for new, (owner, columns) in moved.items():
        added = {k: v for k, v in join.items() if k not in ("on", "join_on")}
        added.update(name=new, source=views[owner], _pbi_table=owner)
        added["on" if "on" in join else "join_on"] = rename_alias(on, alias, new)
        out_joins.append(added)
        split.added[new] = owner
        for d in dimensions:
            d["expr"] = _rewrite_columns(str(d.get("expr") or ""), alias, new, columns)
        measures = [
            (
                replace(m, sql_expr=_rewrite_columns(m.sql_expr, alias, new, columns))
                if m.sql_expr
                else m
            )
            for m in measures
        ]
    return replace(spec, dimensions=dimensions, measures=measures), out_joins, split
