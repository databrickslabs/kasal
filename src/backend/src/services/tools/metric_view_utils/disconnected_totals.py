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

An aggregate CALCULATE filters on that table's own columns only
(``CALCULATE(MAX(Daily[month]), Daily[flag] = "Current Date")``) is a constant too: the total
gets that ``WHERE`` (``disconnected_filters``). A filter that reads another table, a measure or
a function (``TODAY()``) is refused: the measure is left as written and the reason is listed under
``limitations["disconnected_totals_refused"]`` and added to its untranslated reason.

A relationship to Power BI's automatic date table (``LocalDateTable_*``) relates the table to
nothing else, so it is ignored here.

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

from src.utils.sql_compose import SQL, Identifier

from .data_classes import MetricViewSpec, TableInfo
from .disconnected_filters import Refused, calculate_calls, suffix, where_sql
from .measure_allocator import measure_home, move_measure_home
from .source_template import Names, select_all_from, wrap_fact_source
from .utils import to_snake_case
from .yaml_scalars import is_pbi_auto_date_table, uc_yaml_name

MARK = "_disconnected_total"
#: Mapping-row key: why a total filtered on its own table is not a constant (a filter that
#: reads another table, a measure or a function); read by ``add_totals``.
REFUSED = "_disconnected_total_refused"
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
    where: str = ""  # the table's own CALCULATE filter, as SQL over its rows

    def as_dict(self) -> dict[str, str]:
        out = {
            "table": self.table,
            "column": self.column or "",
            "function": self.function,
            "column_name": self.name,
        }
        if self.where:
            out["where"] = self.where
        return out


@dataclass(frozen=True)
class _Call:
    """An aggregate over one table in a DAX text: a plain ``MAX(T[c])`` or a
    ``CALCULATE(MAX(T[c]), <filters on T>)`` (``disconnected_filters``)."""

    begin: int
    stop: int
    aggregate: re.Match
    table: str  # key
    filters: tuple[str, ...] = ()

    def start(self) -> int:
        return self.begin

    def end(self) -> int:
        return self.stop


def _mentions(text: str, table: str) -> bool:
    found = {_key(_table_name(m)) for m in _QUALIFIED.finditer(_STRING.sub('""', text))}
    words = {
        _key(m.group(1) or m.group(2)) for m in _WORD.finditer(_STRING.sub('""', text))
    }
    return table in found or table in words


def _calls(text: str) -> list[_Call]:
    """The aggregates of ``text``: each CALCULATE whose first argument is one aggregate over a
    table and whose filters name that table is one call (filters and all); every other
    aggregate is a plain call."""
    calls: list[_Call] = []
    for c in calculate_calls(text):
        agg = _AGGREGATE.fullmatch(c.first.strip())
        if agg is None or not _valid(agg):
            continue
        table = _aggregated_table(agg)
        if c.filters and any(_mentions(f, table) for f in c.filters):
            if not any(o.begin <= c.start < o.stop for o in calls):
                calls.append(_Call(c.start, c.end, agg, table, tuple(c.filters)))
    for m in _AGGREGATE.finditer(text):
        if _valid(m) and not any(o.begin <= m.start() < o.stop for o in calls):
            calls.append(_Call(m.start(), m.end(), m, _aggregated_table(m)))
    return sorted(calls, key=lambda c: c.begin)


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
        raw_a, raw_b = str(rel.get("from_table") or ""), str(rel.get("to_table") or "")
        if is_pbi_auto_date_table(raw_a) or is_pbi_auto_date_table(raw_b):
            continue  # Power BI's automatic date table relates the table to nothing else
        a, b = _key(raw_a), _key(raw_b)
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


def _single_aggregate(dax: str) -> _Call | None:
    """The one aggregate (plain or filtered on its own table) that ``dax`` is, else None."""
    text = dax.strip()
    calls = _calls(text)
    if len(calls) == 1 and calls[0].begin == 0 and calls[0].stop == len(text):
        return calls[0]
    return None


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
        return select_all_from(uc_yaml_name(info.source_table))
    return None


def _total_sql(total: Total, alias: str) -> str:
    # The column is the model's own name: double any backtick in it.
    quoted = total.column.replace("`", "``") if total.column else ""
    column = f"{alias}.`{quoted}`" if total.column else ""
    function = total.function
    if function == "COUNTROWS":
        return "NULLIF(COUNT(*), 0)"
    if function in ("COUNT", "COUNTA"):
        return f"NULLIF(COUNT({column}), 0)"
    if function == "DISTINCTCOUNT":  # DAX counts the blank as one value
        return f"COUNT(DISTINCT {column}) + MAX(CASE WHEN {column} IS NULL THEN 1 ELSE 0 END)"
    return f"{'AVG' if function == 'AVERAGE' else function}({column})"


def total_refusal(call: _Call, model: _Model) -> str:
    """Why a filtered total cannot be written ("" when it can, or when it is plain)."""
    table = model.tables.get(call.table)
    if not call.filters or table is None:
        return ""
    info = model.infos[table]
    try:
        where_sql(
            list(call.filters), table, lambda c: _physical_column(info, c), _TABLE
        )
    except Refused as refused:
        return f"the total over {table} is not a constant: {refused}"
    return ""


def _total_for(call: _Call, model: _Model) -> Total | None:
    match = call.aggregate
    table = model.tables.get(call.table)
    if table is None or table_query(model.infos[table]) is None:
        return None
    info = model.infos[table]
    function = match.group(1).upper()
    column = None
    if match.group(4) is not None:
        column = _physical_column(info, match.group(4))
        if column is None:
            return None
    where = ""
    if call.filters:
        try:
            where = where_sql(
                list(call.filters), table, lambda c: _physical_column(info, c), _TABLE
            )
        except Refused:
            return None
    parts = [table, column or "rows", function.lower()] + (
        [suffix(where)] if where else []
    )
    name = COLUMN_PREFIX + "_".join(to_snake_case(part) for part in parts)
    return Total(table, column, function, name, where)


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
        body = str((target or {}).get("dax_expression") or "").strip()
        call = _single_aggregate(body)
        if call is not None and (tables is None or call.table in tables):
            out = out[: m.start()] + f"({body})" + out[m.end() :]
    return out


def _without(text: str, calls: list) -> str:
    for m in sorted(calls, key=lambda c: c.start(), reverse=True):
        text = text[: m.start()] + "0" + text[m.end() :]
    return text


def _disconnected(expanded: str, model: _Model) -> set[str]:
    """The tables whose aggregates in ``expanded`` do not reach the measure's other tables."""
    calls = _calls(expanded)
    chosen: set[str] = set()
    for table in sorted({c.table for c in calls} & set(model.tables)):
        others = model.tables_of(
            _without(expanded, [c for c in calls if c.table == table])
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
    all_own = [c for c in _calls(expanded) if c.table in chosen]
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


def _refusal(entry: dict, model: _Model) -> str:
    """Why the measure's total over a disconnected table, filtered on that table, is not
    written ("" when there is no such total)."""
    expanded = _expand(str(entry.get("dax_expression") or ""), model, None)
    chosen = _disconnected(expanded, model)
    for call in _calls(expanded):
        if call.table in chosen:
            reason = total_refusal(call, model)
            if reason:
                return reason
    return ""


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
            reason = _refusal(entry, model)
            if reason:
                entry[REFUSED] = reason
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
        total["table"],
        total["column"] or None,
        total["function"],
        total["column_name"],
        str(total.get("where") or ""),
    )
    where = SQL(f" WHERE {shaped.where}") if shaped.where else SQL("")
    statement = SQL("SELECT {total} FROM (\n{source}\n) {alias}{where}")
    return lambda names: statement.format(
        total=SQL(_total_sql(shaped, _TABLE)),
        source=SQL(names.table(shaped.table, query)),
        alias=Identifier(_TABLE),
        where=where,
    ).render("databricks")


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
    refused_named = {
        str(entry.get("original_name") or entry.get("measure_name") or ""): str(
            entry.pop(REFUSED)
        )
        for entry in mapping
        if REFUSED in entry
    }
    refused = {_key(name): reason for name, reason in refused_named.items()}
    if refused:
        limitations["disconnected_totals_refused"] = dict(sorted(refused_named.items()))
        for spec in specs.values():
            for measure in spec.untranslatable:
                reason = refused.get(_key(measure.original_name))
                if reason and reason not in (measure.skip_reason or ""):
                    measure.skip_reason = "; ".join(
                        x for x in (measure.skip_reason, reason) if x
                    )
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
