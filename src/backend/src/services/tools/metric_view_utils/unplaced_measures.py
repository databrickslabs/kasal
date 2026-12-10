"""Measures that reached no view, each with the reason.

The pipeline groups the measures by the table they are homed on and builds one view per fact.
A measure homed on a table that gets no view (a measure container with no rows, a mapping or
slicer table with no readable source, a calculation group, a table of another model) was in no
view and in no view's untranslated list: it was gone without a reason. The column allocator
moves a measure to the fact its references read when there is one; what is left here reads no
single fact (a selector over several facts, a display string, a slicer label).

``collect_unplaced`` lists those measures, each with where it was homed, why that table has no
view, what its references read and, when the translator says more, why its DAX is not
translatable on its own. The list feeds the run's untranslated items, so every measure given to
the generator is in a view or has a reason.

Pure, apart from calling the translator for its reason; no I/O.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Mapping
from typing import Protocol

from .data_classes import MetricViewSpec, TableInfo, TranslationResult
from .measure_allocator import BROKEN_KEY, CROSS_FACT_KEY, UNASSIGNED, VERDICT_KEY
from .multi_fact_builder import REASON_KEY as MULTI_FACT_REASON_KEY
from .prior_year import HELPER_OF
from .sourceless_tables import reason as sourceless_reason
from .sourceless_tables import refusals
from .utils import to_snake_case

logger = logging.getLogger(__name__)

Row = Mapping[str, object]


class Translator(Protocol):
    """What the reason needs of ``DaxTranslator``."""

    def translate(self, measure: dict, table_key: str) -> TranslationResult: ...


#: ``category`` of a measure that is in no view (``untranslatable_items``).
UNPLACED = "unplaced"
_FACTS_SHOWN = 6
# The columns are in a table the input gives no columns for (no source), or in none at all.
_NO_COLUMNS = "the columns it reads are in no table the input gives columns for"


def _name(row: Row) -> str:
    return str(row.get("original_name") or row.get("measure_name") or "")


def _placed(specs: Mapping[str, MetricViewSpec]) -> set[str]:
    """Power BI names that are in a view or in a view's untranslated list."""
    names: set[str] = set()
    for spec in specs.values():
        for measure in [*spec.measures, *spec.untranslatable]:
            names.add(str(measure.original_name or ""))
    names.discard("")
    return names


def _facts(facts: Iterable[object]) -> str:
    listed = [str(f) for f in facts if f]
    shown = ", ".join(listed[:_FACTS_SHOWN])
    more = len(listed) - _FACTS_SHOWN
    return shown + (f" and {more} more" if more > 0 else "")


def _table_reason(table: str, mquery_tables: Mapping[str, TableInfo]) -> str:
    if table == UNASSIGNED:
        return "it is homed on no table"
    info = mquery_tables.get(table)
    if info is None:
        return (
            f"its table {table} is not a table of the input with a source (a measure "
            "table, a calculation group or a table of another model)"
        )
    if not info.source_table:
        return (
            f"its table {table} has no source the generator can read, so it has no view"
        )
    return f"its table {table} produced no view"


def _reference_reason(row: Row) -> str:
    """What the measure's references read, as the column allocator judged them."""
    broken = row.get(BROKEN_KEY)
    if isinstance(broken, Mapping):
        unknown = broken.get("unknown_columns")
        columns = (
            ", ".join(str(c) for c in unknown if c) if isinstance(unknown, list) else ""
        )
        return f"{_NO_COLUMNS}: {columns}"
    cross = row.get(CROSS_FACT_KEY)
    verdict = row.get(VERDICT_KEY)
    if isinstance(cross, Mapping):
        verdict = {"kind": "cross_fact", "facts": cross.get("facts")}
    if not isinstance(verdict, Mapping):
        return "it reads no column of a fact"
    kind, listed = verdict.get("kind"), verdict.get("facts")
    facts = listed if isinstance(listed, list) else []
    if kind == "ambiguous":
        return f"more than one fact holds every column it reads ({_facts(facts)})"
    if kind == "cross_fact" or (kind != "single" and len(facts) > 1):
        return f"it reads more than one fact ({_facts(facts)}), and a view reads one"
    if kind == "broken":
        return _NO_COLUMNS
    return "it reads no column of a fact"


def _dax_reason(
    row: Row, table: str, translator: Translator
) -> TranslationResult | None:
    """The translator's answer for the measure on its own, None when it cannot say."""
    # The reason is extra: a translator error must not lose the measure (it keeps the
    # placement reason), so any error is logged and the answer is None.
    try:
        return translator.translate(dict(row), table)
    except Exception:  # noqa: BLE001
        logger.debug("no translator reason for %s", _name(row), exc_info=True)
        return None


def unplaced_reason(
    row: Row,
    table: str,
    mquery_tables: Mapping[str, TableInfo],
    rooted: Mapping[str, str],
) -> str:
    """Why one measure is in no view."""
    name = _name(row)
    if name in rooted:
        table = rooted[name]
        return sourceless_reason(table, refusals(mquery_tables).get(table, ""))
    reason = (
        f"in no view: {_table_reason(table, mquery_tables)}, and "
        f"{_reference_reason(row)}"
    )
    multi_fact = row.get(MULTI_FACT_REASON_KEY)
    return f"{reason}; {multi_fact}" if multi_fact else reason


def collect_unplaced(
    groups: Mapping[str, list[dict]],
    specs: Mapping[str, MetricViewSpec],
    mquery_tables: Mapping[str, TableInfo],
    rooted: Mapping[str, str],
    translator: Translator,
) -> list[tuple[str, TranslationResult]]:
    """``(home table, measure)`` for every measure of ``groups`` that is in no view of
    ``specs``, once, with its reason.

    A prior-year helper the pipeline added is left out: it is not a measure of the model.
    """
    placed = _placed(specs)
    out: list[tuple[str, TranslationResult]] = []
    seen: set[str] = set()
    for table, rows in groups.items():
        if table in specs:
            continue
        for row in rows:
            name = _name(row)
            if not name or name in placed or name in seen or row.get(HELPER_OF):
                continue
            seen.add(name)
            why = unplaced_reason(row, table, mquery_tables, rooted)
            answer = _dax_reason(row, table, translator)
            if answer is not None and not answer.sql_expr and answer.skip_reason:
                why = (
                    f"{why}; on its own its DAX is not translated: {answer.skip_reason}"
                )
            out.append(
                (
                    table,
                    TranslationResult(
                        measure_name=str(
                            row.get("measure_name") or to_snake_case(name)
                        ),
                        original_name=name,
                        sql_expr=None,
                        is_translatable=False,
                        skip_reason=why,
                        dax_expression=str(row.get("dax_expression") or ""),
                        confidence="none",
                        category=UNPLACED,
                        dax_class=getattr(answer, "dax_class", None),
                    ),
                )
            )
    return out


def unplaced_items(
    measures: Iterable[tuple[str, TranslationResult]],
) -> list[dict[str, object]]:
    """The serialisable rows of ``collect_unplaced``, with the table each was homed on."""
    return [
        {
            "table_key": table,
            "view_name": None,
            "original_name": m.original_name,
            "dax_expression": m.dax_expression,
            "skip_reason": m.skip_reason,
            "category": m.category,
            "dax_class": m.dax_class,
            "referenced_by": m.referenced_by,
        }
        for table, m in measures
    ]
