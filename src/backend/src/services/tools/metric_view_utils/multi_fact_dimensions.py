"""Which tables with a view of their own are dimensions, not facts, for multi-fact grouping.

``multi_fact_views`` groups the facts a measure reads by the dimensions they share. A table
gets a view of its own when measures are homed on it, which is how a calendar becomes a
view: the report author filed ``Months in Context`` or a wrapper KPI on the date table. Taken
as a fact, the calendar then "shares no conformed dimension" with the facts it filters (it
joins nothing; they join it), and every measure that reads it through such a measure is
refused. In Power BI that table is the dimension that conforms the facts.

A table with a view is a dimension here when one of these holds:

* **A date table.** Power BI marks it (``dataCategory: Time``, "Mark as date table"; the
  config's ``date_tables``, which the config generator fills from the TMDL), or a
  time-intelligence function of the model reads its column
  (``SAMEPERIODLASTYEAR('Calendar'[Date])``) and it is the many side of no relationship
  (DAX accepts a fact's own date column there too). The config generator's fiscal-calendar
  guess (``fiscal_calendar_tables``) is not used: it also matches a fact whose calculated
  column builds a date from a period.
* **The one side of the model's relationships.** Another table with a view relates to it
  many-to-one, and it is the many side of no relationship (except to a date table or an
  automatic date table). A table that is the many side of a relationship to another table
  (a header table its lines relate to, a snowflake level) stays a fact: which side of the
  grouping it is on is not clear from the relationships alone.

Such a table keeps its own view (its own measures are translated there as before). For the
grouping it is not a fact: a measure that reads it and two facts reads the two facts, and the
measures homed on it that read facts are measures of those facts. A table with no
relationship at all stays a fact (a disconnected table filters no fact, so it conforms
nothing). Pure: reads the pipeline's inputs, changes nothing.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from typing import TYPE_CHECKING

from .prior_year import MARK
from .yaml_scalars import is_pbi_auto_date_table

if TYPE_CHECKING:
    from .pipeline import MetricViewPipeline

#: Config key: the tables Power BI marks as date tables (``dataCategory: Time``).
DATE_TABLES_KEY = "date_tables"
#: Time-intelligence functions, by the argument that is the date column (0-based).
_DATE_ARG = {
    **dict.fromkeys(
        (
            "SAMEPERIODLASTYEAR DATEADD DATESYTD DATESQTD DATESMTD PARALLELPERIOD "
            "PREVIOUSYEAR PREVIOUSQUARTER PREVIOUSMONTH PREVIOUSDAY NEXTYEAR NEXTQUARTER "
            "NEXTMONTH NEXTDAY DATESINPERIOD DATESBETWEEN STARTOFYEAR ENDOFYEAR "
            "STARTOFQUARTER ENDOFQUARTER STARTOFMONTH ENDOFMONTH"
        ).split(),
        0,
    ),
    **dict.fromkeys(
        (
            "TOTALYTD TOTALQTD TOTALMTD OPENINGBALANCEYEAR OPENINGBALANCEQUARTER "
            "OPENINGBALANCEMONTH CLOSINGBALANCEYEAR CLOSINGBALANCEQUARTER CLOSINGBALANCEMONTH"
        ).split(),
        1,
    ),
}
_CALL = re.compile(r"\b(" + "|".join(_DATE_ARG) + r")\s*\(", re.IGNORECASE)
_TABLE_OF_COLUMN = re.compile(r"^\s*(?:'((?:[^']|'')+)'|([A-Za-z_][\w.]*))\s*\[")


def _arguments(text: str, open_at: int) -> list[str]:
    """The top-level arguments of the call whose ``(`` is at ``open_at``."""
    args: list[str] = []
    depth, start, quote = 0, open_at + 1, ""
    for i in range(open_at, len(text)):
        ch = text[i]
        if quote:
            quote = "" if ch == quote else quote
        elif ch in "'\"":
            quote = ch
        elif ch in "([{":
            depth += 1
        elif ch in ")]}":
            depth -= 1
            if depth == 0:
                args.append(text[start:i])
                return args
        elif ch == "," and depth == 1:
            args.append(text[start:i])
            start = i + 1
    return args


def time_intelligence_tables(dax: str) -> set[str]:
    """The tables whose column is the date argument of a time-intelligence call."""
    out: set[str] = set()
    for m in _CALL.finditer(dax):
        args = _arguments(dax, m.end() - 1)
        index = _DATE_ARG[m.group(1).upper()]
        if index < len(args):
            col = _TABLE_OF_COLUMN.match(args[index])
            if col:
                out.add((col.group(1) or "").replace("''", "'") or col.group(2))
    return out


def _names(value: object) -> set[str]:
    """Table names from a list, a dict's keys or one string."""
    if isinstance(value, str):
        return {value} if value else set()
    if isinstance(value, Mapping):
        return {str(k) for k in value if k}
    if isinstance(value, Iterable):
        return {str(v) for v in value if v}
    return set()


MARKED = "Power BI marks it as a date table"
TIME_INTELLIGENCE = "time intelligence reads it"


def date_tables(
    config: Mapping[str, object], mapping: Iterable[Mapping]
) -> dict[str, str]:
    """Date table -> why it is one (see the module's first rule): marked in Power BI
    (``MARKED``), or read by a time-intelligence function (``TIME_INTELLIGENCE``, which also
    accepts a fact's own date column, so ``conformed_dimensions`` checks it further)."""
    out: dict[str, str] = {}
    for name in _names(config.get(DATE_TABLES_KEY)):
        out.setdefault(name, MARKED)
    for row in mapping:
        texts = [str(row.get("dax_expression") or row.get("expression") or "")]
        mark = row.get(MARK)
        if isinstance(mark, Mapping):
            texts.append(str(mark.get("dax") or ""))
            if mark.get("calendar"):
                out.setdefault(str(mark["calendar"]), TIME_INTELLIGENCE)
        for text in texts:
            for table in time_intelligence_tables(text):
                out.setdefault(table, TIME_INTELLIGENCE)
    return out


def _many_to_one(rel: Mapping[str, object]) -> tuple[str, str] | None:
    """(many side, one side) of an active many-to-one relationship, else None."""
    if rel.get("is_active") is False:
        return None
    a, b = str(rel.get("from_table") or ""), str(rel.get("to_table") or "")
    card_a = str(rel.get("from_cardinality") or "Many").lower()
    card_b = str(rel.get("to_cardinality") or "One").lower()
    if not a or not b or a == b:
        return None
    if card_a == "many" and card_b == "one":
        return a, b
    if card_a == "one" and card_b == "many":
        return b, a
    return None


def _many_sides(
    relationships: Iterable[Mapping[str, object]], dates: set[str]
) -> tuple[list[tuple[str, str]], dict[str, set[str]]]:
    """The many-to-one pairs, and per table the tables it is the many side of (an automatic
    date table and the tables in ``dates`` left out)."""
    pairs = [p for p in (_many_to_one(r) for r in relationships) if p is not None]
    many_of: dict[str, set[str]] = {}
    for many, one in pairs:
        if not is_pbi_auto_date_table(one) and one not in dates:
            many_of.setdefault(many, set()).add(one)
    return pairs, many_of


def one_side_tables(
    relationships: Iterable[Mapping[str, object]],
    views: set[str],
    dates: set[str],
) -> dict[str, list[str]]:
    """Table with a view -> the tables with a view that relate to it many-to-one, for each
    table that is the many side of no relationship but to a date table (second rule)."""
    pairs, many_of = _many_sides(relationships, dates)
    out: dict[str, list[str]] = {}
    for many, one in pairs:
        if one in views and many in views and not many_of.get(one):
            out.setdefault(one, [])
            if many not in out[one]:
                out[one].append(many)
    return {t: sorted(m) for t, m in out.items()}


def disconnected_tables(
    relationships: Iterable[Mapping[str, object]], views: set[str]
) -> set[str]:
    """The tables with a view that no relationship relates to another table (active or not;
    one to an automatic date table does not count). Such a table filters no fact: for the
    grouping it is neither fact nor dimension, and its aggregates are totals
    (``multi_fact_totals``)."""
    related: set[str] = set()
    for rel in relationships:
        a, b = str(rel.get("from_table") or ""), str(rel.get("to_table") or "")
        if (
            a
            and b
            and a != b
            and not (is_pbi_auto_date_table(a) or is_pbi_auto_date_table(b))
        ):
            related |= {a, b}
    if (
        not related
    ):  # the relationships are not known: nothing is known to be disconnected
        return set()
    return {t for t in views if t not in related}


def conformed_dimensions(
    pipeline: MetricViewPipeline, views: set[str]
) -> dict[str, str]:
    """Table with a view -> why it is a dimension for the grouping (the module's rules)."""
    relationships = list(getattr(pipeline, "_model_relationships", None) or [])
    found = date_tables(pipeline.config, pipeline.mapping)
    marked = {t for t, why in found.items() if why == MARKED}
    _pairs, many_of = _many_sides(relationships, marked)
    # A date column of a fact (``SAMEPERIODLASTYEAR(Sales[Date])``) is not a date table:
    # time intelligence counts only for a table that is the many side of nothing else.
    dates = {t: why for t, why in found.items() if t in marked or not many_of.get(t)}
    out = {t: f"a date table ({why})" for t, why in dates.items() if t in views}
    for table, facts in one_side_tables(relationships, views, set(dates)).items():
        if table in out:
            continue
        more = f" and {len(facts) - 4} more" if len(facts) > 4 else ""
        out[table] = (
            f"the one side of the relationships from {', '.join(facts[:4])}{more}"
        )
    return out
