"""Joins to a table with no Unity Catalog source are not emitted.

A dimension Power BI builds from a file (a SharePoint sheet, an Excel workbook, a web page) has
no table in the warehouse. Its join used to be emitted anyway: with a bare name (``Sheet1``, which
the deploy reads as ``<target>.Sheet1``) or with the placeholder ``<target>.<dimension>`` where
its ingestion task would load it. The deploy then failed and the healer removed the join and
whatever read it, with no reason given to the person reading the report.

Here such a join is removed before the view is written, with the dimensions and measures that
read it, and reported as a gap with the reason and the measures that needed it. A join is kept
when its source is inline SQL, a three-part name that is not such a placeholder, a source-layer
view, or a table the pipeline config lists in ``known_tables`` (an ingestion task that has been
run: list its table there to keep the join).

A qualified name is not enough when the table's Power Query is known to read a file, a sheet or
a web source (``detect_pbi_only_source`` on its M, comments left out): a join source such as
``<target>.Sheet1``, the sheet's name qualified with the target, names no table either, so the
join is removed as well unless its source is a source-layer view or a known table.

Pure functions: no I/O.
"""

from __future__ import annotations

import dataclasses
import re
from collections.abc import Iterable, Mapping

from .data_classes import MetricViewSpec, TableInfo
from .mquery_parser import strip_m_comments
from .pbi_only_ingestion import detect_pbi_only_source
from .source_column_guard import guard_view
from .source_layer_binding import normalized_name
from .utils import to_snake_case

_NO_UC_NAME = (
    "no Unity Catalog source: `{source}` is not a catalog.schema.table name (the dimension "
    "is read from a file or sheet by Power BI)"
)
_PLACEHOLDER = (
    "no Unity Catalog source: the dimension's Power Query reads no warehouse table (a file, a "
    "sheet, a web source), and `{source}` is only the placeholder its ingestion task would "
    "create; load the table and list it in known_tables to keep the join"
)
_FILE_SOURCED = (
    "no Unity Catalog source: the dimension's Power Query reads {kind}, not a warehouse "
    "table, so `{source}` is no table of it; load the table and list it in known_tables "
    "to keep the join"
)


def file_sourced_tables(mquery_expressions: Mapping[str, str]) -> dict[str, str]:
    """``{PBI table (lower case): what its M reads}`` for the tables whose Power Query reads
    a file, a sheet, a web source or rows of the model, not a warehouse table."""
    out: dict[str, str] = {}
    for table, mquery in (mquery_expressions or {}).items():
        found = detect_pbi_only_source(strip_m_comments(str(mquery or "")))
        if found is not None:
            out[str(table).lower()] = getattr(found.kind, "value", str(found.kind))
    return out


def sourceless_leaves(
    mquery_tables: Mapping[str, TableInfo], join_key_map: Mapping[str, object]
) -> dict[str, str]:
    """``{snake leaf: PBI table}`` for the tables with no physical source table: the leaf the
    placeholder ``<target>.<leaf>`` of such a table carries."""
    out: dict[str, str] = {}
    for name in [*join_key_map, *mquery_tables]:
        info = mquery_tables.get(name)
        if info is not None and str(info.source_table or "").strip():
            continue
        out.setdefault(to_snake_case(str(name)).lower(), str(name))
    return out


def unresolvable_reason(
    source: str,
    *,
    namespace: str,
    placeholders: Mapping[str, str],
    known_tables: Iterable[str] = (),
    views: Iterable[str] = (),
    file_kind: str = "",
) -> str:
    """Why a join source has no Unity Catalog table, "" when it has one (or is inline SQL).

    ``namespace``: the target ``catalog.schema``; ``placeholders``: ``sourceless_leaves``;
    ``views``: the source-layer views a join may read; ``file_kind``: what the joined
    table's M reads when that is no warehouse table (``file_sourced_tables``)."""
    text = (source or "").strip()
    if not text or "(" in text or any(ch.isspace() for ch in text):
        return ""
    name = normalized_name(text)
    allowed = {normalized_name(t) for t in [*known_tables, *views]}
    if name in allowed:
        return ""
    if name.count(".") < 2:
        return _NO_UC_NAME.format(source=text)
    space, leaf = name.rsplit(".", 1)
    if space == normalized_name(namespace) and leaf in placeholders:
        return _PLACEHOLDER.format(source=text)
    if file_kind:
        return _FILE_SOURCED.format(source=text, kind=file_kind)
    return ""


@dataclasses.dataclass
class DroppedJoins:
    """What one pass removed: the specs as they are now, the gaps and the removed measures."""

    specs: dict[str, MetricViewSpec]
    gaps: list[dict[str, object]]
    removed: dict[str, list]


def drop_unresolvable_joins(
    specs: Mapping[str, MetricViewSpec],
    *,
    namespace: str,
    placeholders: Mapping[str, str],
    known_tables: Iterable[str] = (),
    views: Iterable[str] = (),
    dimension_of: Mapping[str, str] | None = None,
    file_sourced: Mapping[str, str] | None = None,
) -> DroppedJoins:
    """Remove each join without a Unity Catalog source, with what reads it.

    ``dimension_of``: join alias to PBI table, for the report and to find the table of a
    join; ``file_sourced``: ``file_sourced_tables``. The input specs are not mutated
    (their lists are replaced in copies); the removed measures are marked not translatable with
    the reason, as the source column guard does."""
    known = list(known_tables)
    view_names = list(views)
    out: dict[str, MetricViewSpec] = {}
    gaps: list[dict[str, object]] = []
    removed: dict[str, list] = {}
    for key, spec in specs.items():
        reasons = {}
        for join in spec.joins:
            alias = str(join.get("name") or "")
            table = str(join.get("_pbi_table") or (dimension_of or {}).get(alias) or "")
            reason = unresolvable_reason(
                str(join.get("source") or ""),
                namespace=namespace,
                placeholders=placeholders,
                known_tables=known,
                views=view_names,
                file_kind=(file_sourced or {}).get(table.lower(), ""),
            )
            if reason:
                reasons[str(join.get("name") or "")] = reason
        if not reasons:
            out[key] = spec
            continue
        result = guard_view(
            key,
            joins=list(spec.joins),
            dimensions=list(spec.dimensions),
            measures=list(spec.measures),
            fact_columns=None,
            columns_by_key={},
            key_by_view={},
            unresolvable=reasons,
        )
        out[key] = dataclasses.replace(
            spec,
            joins=result.joins,
            dimensions=result.dimensions,
            measures=result.measures,
            untranslatable=[*spec.untranslatable, *result.removed_measures],
        )
        removed[key] = list(result.removed_measures)
        for alias, reason in sorted(reasons.items()):
            dimension = (dimension_of or {}).get(alias, alias)
            pbi_name = {
                m.measure_name: m.original_name or m.measure_name
                for m in [*spec.measures, *spec.untranslatable]
            }
            needed = {
                pbi_name.get(gap.name, gap.name)
                for gap in result.gaps
                if gap.kind == "measure" and f"join {alias}," in gap.reason
            }
            needed |= _reading_measures(spec, dimension)
            gaps.append(
                {
                    "fact": key,
                    "dimension": dimension,
                    "join": alias,
                    "reason": reason,
                    "measures": sorted(needed),
                }
            )
    return DroppedJoins(out, gaps, removed)


def _reading_measures(spec: MetricViewSpec, dimension: str) -> set[str]:
    """The measures (Power BI names) of the view whose DAX reads a column of ``dimension`` (``Dim[col]`` or
    ``'Dim'[col]``), translated or not."""
    pattern = re.compile(
        rf"(?:'{re.escape(dimension)}'|(?<![\w']){re.escape(dimension)})\s*\[",
        re.IGNORECASE,
    )
    return {
        m.original_name or m.measure_name
        for m in [*spec.measures, *spec.untranslatable]
        if pattern.search(str(m.dax_expression or ""))
    }
