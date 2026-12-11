"""The dimension tables a metric view joins: their columns as dimensions, and their keys.

Three rules, applied to a view once its joins are final (``apply_dimension_tables``):

* **Columns of a joined dimension table.** A view that joins a Power BI dimension table
  through a relationship exposes that table's visible columns as dimensions
  (``<alias>.<column>``), so a visual that groups by ``Dim_Customer[nation]`` has a dimension
  to group by. Which columns: the table's real columns (read mode), else the columns its query
  selects as they are (a column the query renames or computes is not a column of the table the
  join reads). Hidden columns are left out when visibility is known: the config's
  ``dimension_exclusions`` of the table (config-gen fills it from Power BI ``isHidden``). The
  table's own join key only serves the join and is left out. Tables the config already lists
  ``dim_columns`` for (``join_key_map``) keep exactly those. At most
  ``max_dimension_table_columns`` columns per table (config, default 30; 0 adds none).
* **The key through the join.** A dimension that reads the fact's foreign key of a join
  (``source.comp_code``) reads the dimension table's key through the join instead
  (``dim_company.comp_code``), as Power BI groups ``Dim_Company[comp_code]``: a fact row with
  no dimension row falls in the empty group, and the value shown is the dimension's own
  (``0572``, not ``572``). Kept on the fact when the config says the fact's key is visible and
  the dimension's hidden.
* **Join keys of different types.** When the column types are known (the source views'
  columns in read mode, or the config's ``column_types``) and a join compares a number with a
  text, the text side is cast to the number's type (``TRY_CAST(dim.code AS INT)``): a
  zero-padded code ``0572`` then matches ``572`` without knowing the code's width. A text key
  that is not a number matches no row; the view's comment says so.

A metric view's joins are LEFT OUTER joins from the fact (its ``source``), so a dimension
member with no fact row cannot be a row of the view's answer, whichever column is grouped by.
Power BI shows such members for a measure that is not blank there (``DIVIDE(a, b, 0)``); that
difference stays (``stated_differences``).

Pure functions: no I/O.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass

from .data_classes import MetricViewSpec, TableInfo
from .join_columns import final_select, select_list_items
from .utils import col_to_readable, to_snake_case

#: Config key: the most columns of one dimension table that become dimensions.
MAX_COLUMNS_KEY = "max_dimension_table_columns"
DEFAULT_MAX_COLUMNS = 30
#: Mark on a dimension this module added from a table's column list. The prior-year rules do
#: not take such a dimension as a period key (prior_year._period_dimension): which windows a
#: view gets does not change with the columns it exposes.
TABLE_COLUMN = "_dimension_table_column"
#: Config key: ``{table: {column: data type}}``, the column types when no source view says.
COLUMN_TYPES_KEY = "column_types"

_PLAIN_ON = re.compile(
    r"^\s*source\.`?([A-Za-z_]\w*)`?\s*=\s*`?([A-Za-z_]\w*)`?\.`?([A-Za-z_]\w*)`?\s*$"
)
_NUMBER = re.compile(
    r"^(tinyint|byte|smallint|short|int|integer|bigint|long|float|real|double"
    r"|(?:decimal|numeric|dec)(?:\(\s*\d+\s*(?:,\s*\d+\s*)?\))?)$"
)
_TEXT = re.compile(r"^(string|(?:var)?char(?:\(\s*\d+\s*\))?)$")
_SQL_TYPE = {"byte": "TINYINT", "short": "SMALLINT", "integer": "INT", "long": "BIGINT"}
#: Join flags of joins that do not reach a dimension table.
_NOT_A_DIMENSION = (
    "_fact_join_config",
    "_union_mode",
    "_source_embed",
    "_userelationship",
)


@dataclass(frozen=True)
class JoinedTable:
    """One join of a view to a Power BI dimension table."""

    alias: str
    table: str  # the Power BI table
    fact_key: str  # the fact's column of a plain ``source.x = alias.y`` join, else ""
    dim_key: str  # the dimension's column of that join, else ""


@dataclass(frozen=True)
class DimensionTablesOutcome:
    """What ``apply_dimension_tables`` did to one view.

    Attributes:
        through: ``{join name: "<alias>.<key>"}``, the joins whose key is read through the
            join (``add_join_key_dimensions`` reads it so).
        notes: The notes written to the view's comment (casts, column caps).
        keys_read_through: The dimensions that now read a join's key from the dimension.
    """

    through: dict[str, str]
    notes: list[str]
    keys_read_through: list[str]


def max_table_columns(config: Mapping[str, object] | None) -> int:
    """``max_dimension_table_columns`` of the config: an int >= 0, else the default."""
    raw = (config or {}).get(MAX_COLUMNS_KEY, DEFAULT_MAX_COLUMNS)
    try:
        value = int(str(raw))
    except ValueError:
        return DEFAULT_MAX_COLUMNS
    return value if value >= 0 else DEFAULT_MAX_COLUMNS


def joined_tables(
    spec: MetricViewSpec,
    config: Mapping[str, object],
    tables: Iterable[str],
) -> list[JoinedTable]:
    """The view's joins that reach a dimension table of the model, with the table's name."""
    by_alias: dict[str, str] = {}
    join_key_map = config.get("join_key_map")
    for table, entry in (
        join_key_map if isinstance(join_key_map, Mapping) else {}
    ).items():
        if isinstance(entry, Mapping) and entry.get("alias"):
            by_alias.setdefault(str(entry["alias"]).lower(), str(table))
    for table in tables:
        for alias in (table.lower(), to_snake_case(table)):
            by_alias.setdefault(alias, table)
    out: list[JoinedTable] = []
    for join in spec.joins:
        alias = str(join.get("name") or "")
        if (
            not alias
            or not join.get("source")
            or any(join.get(f) for f in _NOT_A_DIMENSION)
        ):
            continue
        table = str(join.get("_pbi_table") or by_alias.get(alias.lower()) or "")
        if not table or table == spec.fact_table_key:
            continue
        on = _PLAIN_ON.match(str(join.get("join_on") or join.get("on") or ""))
        plain = on is not None and on.group(2).lower() == alias.lower()
        out.append(
            JoinedTable(
                alias=alias,
                table=table,
                fact_key=on.group(1) if on is not None and plain else "",
                dim_key=on.group(3) if on is not None and plain else "",
            )
        )
    return out


def table_columns(
    info: TableInfo | None,
    source_columns: list[str] | None,
    *,
    read_mode: bool,
) -> list[str]:
    """The columns a join to the table can read, in the table's order: the source view's real
    columns when known; else the table query's select list (in read mode the join reads that
    query's view, so every output column; else the physical table, so only columns the query
    selects as they are); else its GROUP BY columns. [] when none is known."""
    if source_columns:
        return list(dict.fromkeys(source_columns))
    if info is None:
        return []
    items = select_list_items(final_select(info.full_sql or ""))
    if items is not None:
        return list(dict.fromkeys(name for name, as_is in items if as_is or read_mode))
    return list(dict.fromkeys(info.group_by_columns))


def _taken_names(spec: MetricViewSpec) -> set[str]:
    taken = {str(d.get("name") or "").lower() for d in spec.dimensions}
    return taken | {str(m.measure_name or "").lower() for m in spec.measures}


def _reads(spec: MetricViewSpec, alias: str) -> set[str]:
    """The columns of ``alias`` the view's dimensions already read (lower case)."""
    pattern = re.compile(rf"(?<![\w.]){re.escape(alias)}\.`?(\w+)`?", re.IGNORECASE)
    return {
        c.lower()
        for d in spec.dimensions
        for c in pattern.findall(str(d.get("expr") or ""))
    }


def _join_columns(spec: MetricViewSpec, alias: str) -> set[str]:
    """The columns of ``alias`` its own join's ON clause uses (lower case)."""
    pattern = re.compile(rf"(?<![\w.]){re.escape(alias)}\.`?(\w+)`?", re.IGNORECASE)
    return {
        c.lower()
        for j in spec.joins
        if j.get("name") == alias
        for c in pattern.findall(str(j.get("join_on") or j.get("on") or ""))
    }


def expose_table_columns(
    spec: MetricViewSpec,
    joined: list[JoinedTable],
    *,
    config: Mapping[str, object],
    columns_of: Callable[[str], list[str]],
    fold: Callable[[list[dict]], list[dict]] | None = None,
) -> list[str]:
    """Add the visible columns of each joined dimension table as dimensions (the first rule
    of the module docstring). Returns notes for the view's comment (a table cut to the cap).
    """
    cap = max_table_columns(config)
    exclusions = config.get("dimension_exclusions")
    exclusions = exclusions if isinstance(exclusions, Mapping) else {}
    join_key_map = config.get("join_key_map")
    join_key_map = join_key_map if isinstance(join_key_map, Mapping) else {}
    notes: list[str] = []
    added: list[dict] = []
    taken = _taken_names(spec)
    for table in joined:
        listed = join_key_map.get(table.table)
        if isinstance(listed, Mapping) and listed.get("dim_columns"):
            continue  # the config lists the table's visible columns: get_dim_dimensions
        hidden = {to_snake_case(str(c)) for c in exclusions.get(table.table) or []}
        read = _reads(spec, table.alias)
        keys = {table.dim_key.lower()} if table.dim_key else set()
        keys |= _join_columns(spec, table.alias)
        candidates = [
            c
            for c in columns_of(table.table)
            if c.lower() not in keys
            and c.lower() not in read
            and to_snake_case(c) not in hidden
        ]
        if len(candidates) > cap:
            notes.append(
                f"{table.table} has {len(candidates)} visible columns; the first {cap} "
                f"are dimensions ({MAX_COLUMNS_KEY})."
            )
            candidates = candidates[:cap]
        for column in candidates:
            name = _free_name(to_snake_case(column), table.table, taken)
            if not name:
                continue
            taken.add(name)
            added.append(
                {
                    "name": name,
                    "expr": f"{table.alias}.{column}",
                    "comment": f"{col_to_readable(to_snake_case(column))} from {table.table}",
                    TABLE_COLUMN: True,
                }
            )
    spec.dimensions.extend(fold(added) if fold and added else added)
    return notes


def _free_name(name: str, table: str, taken: set[str]) -> str:
    """``name``, else ``<table>_<name>`` when a dimension or measure has it, else ""."""
    if name and name not in taken:
        return name
    prefixed = f"{to_snake_case(table)}_{name}"
    return prefixed if name and prefixed not in taken else ""


def through_join_keys(
    spec: MetricViewSpec,
    joined: list[JoinedTable],
    *,
    config: Mapping[str, object],
    columns_of: Callable[[str], list[str]],
) -> dict[str, str]:
    """``{join name: "<alias>.<dimension key>"}`` for the joins whose key a dimension reads
    through the join (the second rule of the module docstring): a plain equality join to a
    table known to have its key column, unless the config says the fact's key is visible and
    the dimension's hidden."""
    exclusions = config.get("dimension_exclusions")
    exclusions = exclusions if isinstance(exclusions, Mapping) else {}
    fact_hidden = {
        to_snake_case(str(c)) for c in exclusions.get(spec.fact_table_key) or []
    }
    out: dict[str, str] = {}
    for table in joined:
        if not table.dim_key:
            continue
        if table.dim_key.lower() not in {c.lower() for c in columns_of(table.table)}:
            continue
        dim_hidden = {to_snake_case(str(c)) for c in exclusions.get(table.table) or []}
        if (
            to_snake_case(table.dim_key) in dim_hidden
            and to_snake_case(table.fact_key) not in fact_hidden
        ):
            continue
        out[table.alias] = f"{table.alias}.{table.dim_key}"
    return out


def read_keys_through_joins(
    spec: MetricViewSpec, through: Mapping[str, str]
) -> list[str]:
    """Each dimension that is exactly a join's fact key (``source.comp_code``) reads the
    dimension's key through that join instead. Returns the dimension names changed."""
    by_fact_key: dict[str, str] = {}
    for join in spec.joins:
        target = through.get(str(join.get("name") or ""))
        on = _PLAIN_ON.match(str(join.get("join_on") or join.get("on") or ""))
        if target and on is not None:
            by_fact_key.setdefault(on.group(1).lower(), target)
    changed: list[str] = []
    for dim in spec.dimensions:
        bare = re.fullmatch(r"\s*source\.`?(\w+)`?\s*", str(dim.get("expr") or ""))
        target = by_fact_key.get(bare.group(1).lower()) if bare else None
        if not target:
            continue
        dim["expr"] = target
        alias = target.split(".", 1)[0]
        dim["comment"] = (
            f"{dim.get('comment') or col_to_readable(str(dim.get('name')))}; read from "
            f"{alias} through the join, as Power BI groups by the dimension's column"
        )
        changed.append(str(dim.get("name")))
    return changed


def _kind(dtype: str) -> str:
    text = re.sub(r"\s+", "", (dtype or "").lower())
    if _NUMBER.match(text):
        return "number"
    if _TEXT.match(text):
        return "text"
    return ""


def _sql_type(dtype: str) -> str:
    text = re.sub(r"\s+", "", dtype.lower())
    return _SQL_TYPE.get(text, text.upper())


def column_types(
    config: Mapping[str, object], source_types: Mapping[str, Mapping[str, str]] | None
) -> dict[str, dict[str, str]]:
    """``{table: {column (lower case): type}}``: the config's ``column_types``, overridden by
    the source views' real types."""
    out: dict[str, dict[str, str]] = {}
    configured = config.get(COLUMN_TYPES_KEY)
    for table, cols in (configured if isinstance(configured, Mapping) else {}).items():
        if isinstance(cols, Mapping):
            out[str(table)] = {str(c).lower(): str(t) for c, t in cols.items() if t}
    for table, cols in (source_types or {}).items():
        out.setdefault(str(table), {}).update({c.lower(): t for c, t in cols.items()})
    return out


def align_join_key_types(
    spec: MetricViewSpec,
    joined: list[JoinedTable],
    types: Mapping[str, Mapping[str, str]],
) -> list[str]:
    """Rewrite each plain join whose two keys are a number and a text (the third rule of the
    module docstring). Returns one note per rewritten join, for the view's comment."""
    fact_types = types.get(spec.fact_table_key) or {}
    notes: list[str] = []
    for table in joined:
        if not table.fact_key:
            continue
        fact_type = str(fact_types.get(table.fact_key.lower()) or "")
        dim_type = str((types.get(table.table) or {}).get(table.dim_key.lower()) or "")
        kinds = (_kind(fact_type), _kind(dim_type))
        if kinds == ("number", "text"):
            on = (
                f"source.{table.fact_key} = TRY_CAST({table.alias}.{table.dim_key} "
                f"AS {_sql_type(fact_type)})"
            )
        elif kinds == ("text", "number"):
            on = (
                f"TRY_CAST(source.{table.fact_key} AS {_sql_type(dim_type)}) = "
                f"{table.alias}.{table.dim_key}"
            )
        else:
            continue
        for join in spec.joins:
            if join.get("name") == table.alias:
                join["join_on"] = on
                join.pop("on", None)
        notes.append(
            f"Join {table.alias}: source.{table.fact_key} is {fact_type.upper()} and "
            f"{table.table}.{table.dim_key} is {dim_type.upper()}; the keys are compared as "
            "numbers (the text key cast with TRY_CAST), so a zero-padded code such as "
            "'0572' matches 572. A text key that is not a number matches no fact row."
        )
    return notes


#: A DIVIDE with an alternate result (``DIVIDE(a, b, 0)``): not blank where a and b are.
_ARGUMENT = r"(?:[^(),]|\((?:[^()]|\([^()]*\))*\))*"
_DIVIDE_ALTERNATE = re.compile(
    rf"\bDIVIDE\s*\({_ARGUMENT},{_ARGUMENT},\s*[^\s)]", re.IGNORECASE
)

EMPTY_MEMBER_TEXT = (
    "A dimension member with no fact row is no row of this view (LEFT OUTER JOIN from "
    "the fact); Power BI shows it for {measures}."
)


def empty_member_notes(spec: MetricViewSpec) -> list[str]:
    """The stated difference of a view whose measures Power BI shows on dimension members
    without fact rows (a ``DIVIDE`` with an alternate result): those members are no row of
    the view. One note naming the measures, or none."""
    names = [
        m.measure_name
        for m in spec.measures
        if _DIVIDE_ALTERNATE.search(str(getattr(m, "dax_expression", "") or ""))
    ]
    if not names:
        return []
    return [EMPTY_MEMBER_TEXT.format(measures=", ".join(sorted(names)))]


def with_notes(comment: str, notes: list[str]) -> str:
    """``comment`` with ``notes`` set in before its list of untranslatable measures, which a
    comment over Unity Catalog's limit loses first."""
    if not notes:
        return comment
    head, mark, tail = (comment or "").partition("\nUntranslatable:")
    return "\n".join([head.rstrip("\n"), *notes]) + (f"\n{mark}{tail}" if mark else "")


def apply_dimension_tables(
    spec: MetricViewSpec,
    *,
    config: Mapping[str, object],
    mquery_tables: Mapping[str, TableInfo],
    source_columns: Mapping[str, list[str]],
    source_types: Mapping[str, Mapping[str, str]] | None,
    read_mode: bool,
    fold: Callable[[list[dict]], list[dict]] | None = None,
) -> DimensionTablesOutcome:
    """The three rules of the module docstring on one view. The notes are also written to
    the view's comment."""
    joined = joined_tables(spec, config, mquery_tables)
    if not joined:
        return DimensionTablesOutcome({}, [], [])

    def columns_of(table: str) -> list[str]:
        return table_columns(
            mquery_tables.get(table), source_columns.get(table), read_mode=read_mode
        )

    through = through_join_keys(spec, joined, config=config, columns_of=columns_of)
    changed = read_keys_through_joins(spec, through)
    notes = align_join_key_types(spec, joined, column_types(config, source_types))
    notes += expose_table_columns(
        spec, joined, config=config, columns_of=columns_of, fold=fold
    )
    notes += empty_member_notes(spec)
    spec.dimension_notes.extend(notes)
    spec.comment = with_notes(spec.comment, notes)
    return DimensionTablesOutcome(through, notes, changed)
