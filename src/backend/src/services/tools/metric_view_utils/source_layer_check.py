"""Offline check: every column a metric view reads is a column of the source-layer view it reads.

In read mode the generator writes both the source-layer DDL and the metric-view YAML. This
reads the columns each view's DDL declares (``source_view_columns``) and checks every
``<alias>.<column>`` of every YAML against them: the fact's ``source.<col>``, each join's
``<join>.<col>`` and ON clause, and, for a view whose source is a query over source views (a
combined view of several facts), each ``f.<col>`` that query reads. It also names a column of a
materialized source view that Delta refuses (a space, a comma, parentheses...).

A view whose columns the DDL does not show (``SELECT *`` of a table) is listed as unchecked, but
the DAX calculated columns its DDL leaves as a ``-- TODO calc column`` (``todo_steps``) are known
NOT to exist there: a reference to one is named like any missing column. Nothing is changed: the result is a report per metric view, so a reference that
would fail on deploy with UNRESOLVED_COLUMN is named before anything is sent.

Pure functions: no I/O.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import TypedDict

import yaml

from .source_columns import columns_read, is_physical_name
from .source_layer_binding import normalized_name
from .source_view_columns import Physical, output_columns, view_columns

_TARGET = re.compile(
    r"\bVIEW\s+((?:`[^`]+`|[\w-]+)(?:\.(?:`[^`]+`|[\w-]+)){2})", re.IGNORECASE
)
_MATERIALIZED = re.compile(r"\bMATERIALIZED\s+VIEW\b", re.IGNORECASE)
_BRANCH_FROM = re.compile(
    r"\bFROM\s+((?:`[^`]+`|[\w-]+)(?:\.(?:`[^`]+`|[\w-]+)){2})\s+(?:AS\s+)?(\w+)",
    re.IGNORECASE,
)
_UNION = re.compile(r"\bUNION\s+ALL\b", re.IGNORECASE)
#: A calculated column a source view leaves as a TODO, in its DDL and in its ``todo_steps``.
_TODO_CALC = re.compile(
    r"(?:--\s*TODO\s+calc\s+column|^CalcColumn)\s+'([^']+)'",
    re.IGNORECASE | re.MULTILINE,
)
_MAX_PROBLEMS = 50
#: The name the check gives a view's own source query.
_QUERY = "the source query"


def _leaf(name: str) -> str:
    return normalized_name(name).split(".")[-1]


def layer_columns(
    ddl_map: Mapping[str, object],
    physical: Physical | None = None,
) -> tuple[dict[str, frozenset[str]], dict[str, str], list[str]]:
    """``({view leaf: columns (lower case)}, {view leaf: table}, [problems of the DDL])``.

    Only views whose columns the DDL shows are in the first map. The problems are columns a
    materialized view refuses."""
    columns: dict[str, frozenset[str]] = {}
    tables: dict[str, str] = {}
    problems: list[str] = []
    for table, raw in (ddl_map or {}).items():
        entry = raw if isinstance(raw, Mapping) else {}
        ddl = str(entry.get("ddl") or "")
        target = _TARGET.search(ddl)
        if entry.get("error") or not target:
            continue
        leaf = _leaf(target.group(1))
        tables[leaf] = str(table)
        names = view_columns(ddl, physical)
        if not names:
            continue
        columns[leaf] = frozenset(n.lower() for n in names)
        if _MATERIALIZED.search(ddl.split("\nAS\n", 1)[0]):
            refused = [n for n in names if not is_physical_name(n) and _refused(n)]
            if refused:
                problems.append(
                    f"source view {leaf}: column(s) {', '.join(refused)} have characters "
                    "a materialized view refuses (space , ; { } ( ) = tab newline)"
                )
    return columns, tables, problems


def todo_columns(
    ddl_map: Mapping[str, object], physical: Physical | None = None
) -> dict[str, frozenset[str]]:
    """``{view leaf: calculated columns (lower case) it leaves as a TODO}`` of the views whose
    columns the DDL does not show (``SELECT *``): those columns are known to be absent.
    """
    shown, _tables, _problems = layer_columns(ddl_map, physical)
    out: dict[str, frozenset[str]] = {}
    for raw in (ddl_map or {}).values():
        entry = raw if isinstance(raw, Mapping) else {}
        ddl = str(entry.get("ddl") or "")
        target = _TARGET.search(ddl)
        if entry.get("error") or not target:
            continue
        leaf = _leaf(target.group(1))
        steps = "\n".join(str(s) for s in _items(entry.get("todo_steps")))
        names = {n.lower() for n in _TODO_CALC.findall(f"{ddl}\n{steps}")}
        if names and leaf not in shown:
            out[leaf] = frozenset(names)
    return out


def _refused(name: str) -> bool:
    return bool(re.search(r"[ ,;{}()\n\t=]", name))


def _items(value: object) -> list[object]:
    """``value`` when it is a list, else ``[]``."""
    return list(value) if isinstance(value, list) else []


def _texts(spec: Mapping[str, object]) -> list[tuple[str, str]]:
    """``(what, SQL text)`` of every expression of a metric-view YAML."""
    out: list[tuple[str, str]] = []
    for kind in ("dimensions", "measures"):
        for item in _items(spec.get(kind)):
            if isinstance(item, Mapping):
                out.append(
                    (f"{kind[:-1]} {item.get('name')}", str(item.get("expr") or ""))
                )
    if spec.get("filter"):
        out.append(("filter", str(spec.get("filter"))))
    return out


def _joins(spec: Mapping[str, object]) -> list[Mapping[str, object]]:
    """Every join of the YAML, nested ones (a join of a join) included."""
    out: list[Mapping[str, object]] = []
    pending = _items(spec.get("joins"))
    while pending:
        join = pending.pop(0)
        if isinstance(join, Mapping):
            out.append(join)
            pending.extend(_items(join.get("joins")))
    return out


def _missing(
    text: str,
    alias: str,
    cols: frozenset[str] | None,
    view: str,
    absent: frozenset[str] = frozenset(),
) -> list[str]:
    if cols is None:
        return [
            f"reads {alias}.{c}, which {view} leaves as a TODO calculated column"
            for c in sorted(columns_read(text, alias) & absent)
        ]
    return [
        f"reads {alias}.{c}, which {view} does not have"
        for c in sorted(columns_read(text, alias) - cols)
    ]


def _source_query_problems(
    source: str,
    columns: Mapping[str, frozenset[str]],
    absent: Mapping[str, frozenset[str]],
) -> list[str]:
    """``f.<col>`` of each UNION ALL branch of a source query, against the branch's view."""
    problems: list[str] = []
    for branch in _UNION.split(source):
        found = _BRANCH_FROM.search(branch)
        if not found:
            continue
        leaf, alias = _leaf(found.group(1)), found.group(2)
        problems += [
            f"source query {p}"
            for p in _missing(
                branch, alias, columns.get(leaf), leaf, absent.get(leaf, frozenset())
            )
        ]
    return problems


def check_view(
    yaml_text: str,
    columns: Mapping[str, frozenset[str]],
    absent: Mapping[str, frozenset[str]] | None = None,
) -> tuple[list[str], list[str]]:
    """``(problems, unchecked views)`` of one metric view's YAML. ``absent``: the TODO
    calculated columns of the views whose columns are not known (``todo_columns``)."""
    absent = absent or {}
    try:
        spec = yaml.safe_load(yaml_text or "")
    except yaml.YAMLError as error:
        return [f"YAML not readable: {error}"[:300]], []
    if not isinstance(spec, Mapping):
        return [], []
    problems: list[str] = []
    source = str(spec.get("source") or "")
    aliases: dict[str, str] = {}
    if re.fullmatch(r"\s*[\w`.-]+\s*", source):
        aliases["source"] = _leaf(source)
    elif source.strip():
        problems += _source_query_problems(source, columns, absent)
        query_columns = output_columns(source)
        if query_columns:
            columns = {**columns, _QUERY: frozenset(c.lower() for c in query_columns)}
            aliases["source"] = _QUERY
    for join in _joins(spec):
        if join.get("name") and join.get("source"):
            aliases[str(join["name"])] = _leaf(str(join["source"]))
    unchecked = [leaf for leaf in aliases.values() if leaf not in columns]
    texts = _texts(spec)
    texts += [
        (f"join {j.get('name')}", str(j.get("on") or j.get("join_on") or ""))
        for j in _joins(spec)
    ]
    for what, text in texts:
        for alias, leaf in aliases.items():
            problems += [
                f"{what} {p}"
                for p in _missing(
                    text, alias, columns.get(leaf), leaf, absent.get(leaf, frozenset())
                )
            ]
    return problems, sorted(set(unchecked))


class SourceColumnCheck(TypedDict):
    """The report of ``check_source_layer_references``."""

    views_checked: int
    problems: dict[str, list[str]]
    source_layer: list[str]
    unchecked_sources: list[str]


def check_source_layer_references(
    yaml_by_view: Mapping[str, object],
    ddl_map: Mapping[str, object],
    physical: Physical | None = None,
) -> SourceColumnCheck:
    """The read-mode consistency report: ``{views_checked, problems: {view: [...]},
    source_layer: [...], unchecked_sources: [...]}``. ``problems`` is empty when every
    reference resolves (as far as the DDL shows the columns). ``physical``: listed columns of
    the tables a view reads with ``*`` (``source_view_columns.physical_columns``)."""
    columns, _tables, layer_problems = layer_columns(ddl_map, physical)
    absent = todo_columns(ddl_map, physical)
    problems: dict[str, list[str]] = {}
    unchecked: set[str] = set()
    checked = 0
    for view, text in (yaml_by_view or {}).items():
        if not isinstance(text, str):
            continue
        checked += 1
        found, not_checked = check_view(text, columns, absent)
        unchecked.update(not_checked)
        if found:
            problems[str(view)] = found[:_MAX_PROBLEMS]
    return {
        "views_checked": checked,
        "problems": problems,
        "source_layer": layer_problems,
        "unchecked_sources": sorted(unchecked),
    }
