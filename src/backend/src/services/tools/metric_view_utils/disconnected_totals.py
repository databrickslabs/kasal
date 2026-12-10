"""An aggregate over a table that has no relationship to the rest of the measure: a constant.

In DAX a filter reaches a table only along relationships. A measure such as
``DIVIDE([Net Revenue], SUM(Sales_Targets[target_revenue]))``, where ``Sales_Targets`` has no
relationship path to the tables ``[Net Revenue]`` reads, divides by the same number in every cell:
the grand total of ``Sales_Targets`` (within that table's own Power Query). No query of the fact's
view can filter it.

Two steps, around the translation the pipeline already does (as ``prior_year`` does):

1. ``take_out`` (before allocation): each such aggregate is replaced by ``MAX(<Home>[<column>])``,
   a column the fact's source will hold, ``_kasal_total_<table>_<column>_<aggregate>``. The measure
   then reads its home fact only and is homed and translated like any other. A bare reference to a
   measure that is nothing but such an aggregate (``[Total Target]``) is replaced the same way.
2. ``add_totals`` (after the views are built): the fact's source becomes a query that adds each
   total as a column, ``(SELECT SUM(...) FROM (<the table's query>))``, every measure gets its DAX
   back, and what was built is recorded under ``limitations["disconnected_totals"]``.

The column is a scalar subquery in the source, not in the measure: a metric view measure is an
aggregate over the source's rows (``docs.databricks.com/.../metric-views``), and a constant column
read with ``MAX`` is one. ``MAX`` over any group of rows gives the total, so the value is the same in
every cell, as in Power BI.

Only when the model's relationships describe the measure's other tables and none of them reaches
the aggregated table over any relationship (active or not, either direction). When one does, the
measure stays a cross-fact gap: there the total does depend on the query's filters. Skipped with
``disconnected_totals: false`` in the pipeline config.

In read mode (``read_from_source_layer``) the fact is its source view and the total reads the
unrelated table's source view, ``(SELECT SUM(...) FROM (SELECT * FROM <its source view>))``; a table
with no source view keeps its query (``source_template.py``).
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass

from .data_classes import MetricViewSpec, TableInfo
from .measure_allocator import measure_home, move_measure_home
from .source_template import Names, wrap_fact_source
from .utils import to_snake_case
from .yaml_scalars import uc_yaml_name

MARK = "_disconnected_total"
COLUMN_PREFIX = "_kasal_total_"
_PRIOR_YEAR_MARK = "_prior_year"  # prior_year.MARK: that pass restores the DAX itself
_SOURCE = "_kt_src"
_TABLE = "_kt_t"

_TABLE_TOKEN = r"(?:'((?:[^']|'')+)'|([A-Za-z_]\w*))"
_AGGREGATE = re.compile(
    r"\b(SUM|AVERAGE|MIN|MAX|COUNT|COUNTA|COUNTROWS|DISTINCTCOUNT)\s*\(\s*"
    + _TABLE_TOKEN
    + r"\s*(?:\[\s*([^\]]+?)\s*\])?\s*\)",
    re.IGNORECASE,
)
_QUALIFIED = re.compile(_TABLE_TOKEN + r"\s*\[")
_BARE_MEASURE = re.compile(r"(?<![\w'\]])\[([^\]]+)\]")
_WORD = re.compile(r"'((?:[^']|'')+)'|\b([A-Za-z_]\w*)\b")
_STRING = re.compile(r'"(?:[^"]|"")*"')
_PLAIN = re.compile(r"^[A-Za-z_]\w*$")


@dataclass(frozen=True)
class Total:
    """One aggregate over a table that does not reach the measure's other tables."""

    table: str
    column: str | None
    function: str
    name: str

    def as_dict(self) -> dict[str, str]:
        return {
            "table": self.table,
            "column": self.column or "",
            "function": self.function,
            "column_name": self.name,
        }


def enabled(config: Mapping[str, object] | None) -> bool:
    return (config or {}).get("disconnected_totals") is not False


def _key(name: object) -> str:
    return re.sub(r"\s+", "", str(name or "")).lower()


def _components(relationships: Iterable[Mapping]) -> dict[str, int]:
    """Each table the relationships name, mapped to its connected component (undirected)."""
    parent: dict[str, str] = {}

    def find(table: str) -> str:
        parent.setdefault(table, table)
        while parent[table] != table:
            parent[table] = parent[parent[table]]
            table = parent[table]
        return table

    for rel in relationships:
        a, b = _key(rel.get("from_table")), _key(rel.get("to_table"))
        if a and b:
            parent[find(a)] = find(b)
    roots: dict[str, int] = {}
    return {t: roots.setdefault(find(t), len(roots)) for t in list(parent)}


def _table_name(match: re.Match, first: int = 1) -> str:
    """The table a match names: group ``first`` is the quoted name, the next one the bare name."""
    return (match.group(first) or "").replace("''", "'") or match.group(first + 1) or ""


def _aggregated_table(match: re.Match) -> str:
    """The table an ``_AGGREGATE`` match aggregates (its groups 2 and 3)."""
    return _key(_table_name(match, 2))


class _Model:
    """What ``take_out`` reads of the model: its measures, tables and relationships."""

    def __init__(
        self,
        mapping: list[dict],
        mquery_tables: Mapping[str, TableInfo],
        relationships: list[dict],
    ) -> None:
        self.by_name = {
            _key(entry.get(field)): entry
            for entry in mapping
            for field in ("measure_name", "original_name")
            if entry.get(field)
        }
        self.tables = {_key(k): k for k in mquery_tables}
        self.infos = mquery_tables
        self.components = _components(relationships)

    def tables_of(self, dax: str, seen: set[str] | None = None) -> set[str]:
        """The tables a DAX expression reads, through the measures it references too (keys)."""
        seen = set() if seen is None else seen
        text = _STRING.sub('""', dax)
        found = {_key(_table_name(m)) for m in _QUALIFIED.finditer(text)}
        for m in _WORD.finditer(text):
            word = _key(m.group(1) or m.group(2))
            if word in self.tables:
                found.add(word)
        for m in _BARE_MEASURE.finditer(text):
            ref = _key(m.group(1))
            entry = self.by_name.get(ref)
            if entry is None or ref in seen:
                continue
            seen.add(ref)
            found |= self.tables_of(str(entry.get("dax_expression") or ""), seen)
        return {t for t in found if t}

    def reaches(self, table: str, others: set[str]) -> bool:
        """Whether ``table`` shares a relationship component with any of ``others``."""
        mine = self.components.get(table)
        return mine is not None and any(self.components.get(o) == mine for o in others)


def _single_aggregate(dax: str) -> re.Match | None:
    match = _AGGREGATE.fullmatch(dax.strip())
    return match if match is not None and _valid(match) else None


def _valid(match: re.Match) -> bool:
    function, column = match.group(1).upper(), match.group(4)
    return bool((function == "COUNTROWS") == (column is None))


def _physical_column(info: TableInfo, column: str) -> str | None:
    """The table's column that the DAX column names, or None when the table does not have it."""
    names: list[str] = list(info.group_by_columns or [])
    for agg in info.aggregate_columns or []:
        names += [str(agg.get("name") or ""), str(agg.get("source_col") or "")]
    names += [str(c.get("name") or "") for c in info.calculated_columns or []]
    wanted = _key(column).replace("_", "")
    for name in names:
        if name and _key(name).replace("_", "") == wanted:
            return name
    if not names and _PLAIN.match(column):
        return column  # the table's columns are not known: the DAX name is taken as it stands
    return None


def table_query(info: TableInfo) -> str | None:
    """The rows of a Power BI table as SQL: its native query, its Power Query as SQL, or its table."""
    if info.native_query_sql:
        return info.native_query_sql
    if re.match(r"^\s*(SELECT|WITH)\b", info.full_sql or "", re.IGNORECASE):
        return info.full_sql
    if info.source_table:
        return f"SELECT * FROM {uc_yaml_name(info.source_table)}"
    return None


def _total_sql(total: Total, alias: str) -> str:
    column = f"{alias}.`{total.column}`" if total.column else ""
    function = total.function
    if function == "COUNTROWS":
        return "NULLIF(COUNT(*), 0)"
    if function in ("COUNT", "COUNTA"):
        return f"NULLIF(COUNT({column}), 0)"
    if function == "DISTINCTCOUNT":  # DAX counts the blank as one value
        return f"COUNT(DISTINCT {column}) + MAX(CASE WHEN {column} IS NULL THEN 1 ELSE 0 END)"
    return f"{'AVG' if function == 'AVERAGE' else function}({column})"


def _total_for(match: re.Match, model: _Model) -> Total | None:
    table = model.tables.get(_aggregated_table(match))
    if table is None or table_query(model.infos[table]) is None:
        return None
    function = match.group(1).upper()
    column = None
    if match.group(4) is not None:
        column = _physical_column(model.infos[table], match.group(4))
        if column is None:
            return None
    name = COLUMN_PREFIX + "_".join(
        to_snake_case(part) for part in (table, column or "rows", function.lower())
    )
    return Total(table, column, function, name)


def _home(entry: dict, others: set[str], model: _Model) -> str | None:
    """The fact the measure lives on: its own home when that is one of its other tables' facts,
    else the one fact among those tables."""
    home = measure_home(entry)
    if home is not None and _key(home) in others and home in model.infos:
        return home
    facts = [
        model.tables[t] for t in sorted(others) if model.infos[model.tables[t]].is_fact
    ]
    return facts[0] if len(facts) == 1 else None


def _expand(dax: str, model: _Model, tables: set[str] | None) -> str:
    """``dax`` with each bare reference to a measure that is one aggregate written out as that
    aggregate, when it aggregates one of ``tables`` (any table when None)."""
    out = dax
    for m in reversed(list(_BARE_MEASURE.finditer(dax))):
        target = model.by_name.get(_key(m.group(1)))
        call = _single_aggregate(str((target or {}).get("dax_expression") or ""))
        if call is not None and (tables is None or _aggregated_table(call) in tables):
            out = out[: m.start()] + f"({call.group(0).strip()})" + out[m.end() :]
    return out


def _without(text: str, calls: list[re.Match]) -> str:
    for m in sorted(calls, key=lambda c: c.start(), reverse=True):
        text = text[: m.start()] + "0" + text[m.end() :]
    return text


def _disconnected(expanded: str, model: _Model) -> set[str]:
    """The tables whose aggregates in ``expanded`` do not reach the measure's other tables."""
    calls = [m for m in _AGGREGATE.finditer(expanded) if _valid(m)]
    chosen: set[str] = set()
    for table in sorted({_aggregated_table(m) for m in calls} & set(model.tables)):
        others = model.tables_of(
            _without(expanded, [m for m in calls if _aggregated_table(m) == table])
        )
        if not others or table in others or model.reaches(table, others):
            continue
        if any(
            o in model.components for o in others
        ):  # the relationships describe them
            chosen.add(table)
    return chosen


def _rewrite(entry: dict, model: _Model) -> tuple[str, list[Total], str] | None:
    """The measure's DAX with its disconnected totals as columns of its home, the totals, the home."""
    dax = str(entry.get("dax_expression") or "")
    chosen = _disconnected(_expand(dax, model, None), model)
    if not chosen:
        return None
    expanded = _expand(dax, model, chosen)
    all_own = [
        m
        for m in _AGGREGATE.finditer(expanded)
        if _valid(m) and _aggregated_table(m) in chosen
    ]
    others = model.tables_of(_without(expanded, all_own))
    home = _home(entry, others, model)
    if home is None:
        return None
    ref = home if _PLAIN.match(home) else "'" + home.replace("'", "''") + "'"
    totals: list[Total] = []
    out = expanded
    for m in reversed(all_own):
        total = _total_for(m, model)
        if total is None:
            return None
        totals.append(total)
        out = out[: m.start()] + f"MAX({ref}[{total.name}])" + out[m.end() :]
    return out, list(reversed(totals)), home


def take_out(
    mapping: list[dict],
    mquery_tables: Mapping[str, TableInfo],
    relationships: list[dict] | None,
    config: Mapping[str, object] | None,
) -> list[str]:
    """Replace each disconnected total by a column of the measure's home (see module). The
    original DAX and the totals stay under ``MARK``. Returns the measures changed."""
    if not enabled(config) or not relationships or not mquery_tables:
        return []
    model = _Model(mapping, mquery_tables, relationships)
    changed: list[str] = []
    for entry in mapping:
        if _PRIOR_YEAR_MARK in entry or MARK in entry:
            continue
        found = _rewrite(entry, model)
        if found is None:
            continue
        dax, totals, home = found
        entry[MARK] = {
            "dax": entry.get("dax_expression"),
            "totals": [t.as_dict() for t in totals],
        }
        entry["dax_expression"] = dax
        if measure_home(entry) != home:
            move_measure_home(entry, home)
        changed.append(
            str(entry.get("original_name") or entry.get("measure_name") or "")
        )
    return changed


def compose_source(body: str, columns: Mapping[str, str]) -> str:
    """The source query: the fact (``body``) with each total as a column (``{name: query}``)."""
    select = [f"{_SOURCE}.*"] + [
        f"({query}) AS {name}" for name, query in columns.items()
    ]
    return "SELECT " + ", ".join(select) + f"\nFROM (\n{body}\n) {_SOURCE}"


def _total_query(
    total: Mapping[str, str], mquery_tables: Mapping[str, TableInfo]
) -> Callable[[Names], str] | None:
    """The total's scalar query, given how the table's rows are named (``source_template``)."""
    info = mquery_tables.get(total["table"])
    query = table_query(info) if info is not None else None
    if query is None:
        return None
    shaped = Total(
        total["table"], total["column"] or None, total["function"], total["column_name"]
    )
    return (
        lambda names: f"SELECT {_total_sql(shaped, _TABLE)} FROM (\n"
        f"{names.table(shaped.table, query)}\n) {_TABLE}"
    )


def _with_totals(
    columns: Mapping[str, Callable[[Names], str]],
) -> Callable[[str, Names], str]:
    """The source builder: the fact (``body``) with each total's query as a column."""

    def build(body: str, names: Names) -> str:
        return compose_source(
            body, {name: query(names) for name, query in columns.items()}
        )

    return build


def add_totals(
    specs: Mapping[str, MetricViewSpec],
    mapping: list[dict],
    mquery_tables: Mapping[str, TableInfo],
    limitations: dict,
    fact_query: Callable[[MetricViewSpec], str],
) -> list[str]:
    """Give each view whose measures read a total the column in its source, and every measure its
    DAX back (in ``specs`` and in ``mapping``). ``fact_query(spec)`` is the fact as a query. Returns
    the views that changed."""
    marked = {
        _key(entry.get(field)): entry[MARK]
        for entry in mapping
        if MARK in entry
        for field in ("original_name", "measure_name")
        if entry.get(field)
    }
    if not marked:
        return []
    changed: list[str] = []
    report: list[dict[str, object]] = []
    for key, spec in specs.items():
        columns: dict[str, Callable[[Names], str]] = {}
        for measure in [*spec.measures, *spec.untranslatable]:
            info = marked.get(_key(measure.original_name)) or marked.get(
                _key(measure.measure_name)
            )
            if info is None:
                continue
            measure.dax_expression = str(info["dax"])
            if measure not in spec.measures:
                continue
            for total in info["totals"]:
                name = total["column_name"]
                query = _total_query(total, mquery_tables)
                if query is not None and re.search(
                    rf"\bsource\.{name}\b", measure.sql_expr or ""
                ):
                    columns[name] = query
                    report.append(
                        {"view": key, "measure": measure.original_name, **total}
                    )
        if columns:
            wrap_fact_source(spec, _with_totals(columns), fact_query)
            spec.derived_source_columns.extend(
                c for c in columns if c not in spec.derived_source_columns
            )
            changed.append(key)
    for entry in mapping:
        info = entry.pop(MARK, None)
        if info is not None:
            entry["dax_expression"] = info["dax"]
    if report:
        limitations["disconnected_totals"] = report
    return changed
