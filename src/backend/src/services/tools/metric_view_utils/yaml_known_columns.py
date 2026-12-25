"""The columns a metric-view measure may reference as ``source.<col>``.

The emitter drops a measure that references any other column: it would fail on deploy with
UNRESOLVED_COLUMN (a dimension-table column, or a column Power Query computes).
"""

from __future__ import annotations

import re

from . import window_specs
from .data_classes import MetricViewSpec
from .measure_order import order_by_dependencies


def unknown_column_refs(refs: set[str], known: set[str]) -> set[str]:
    """The references no known column matches. Column names are case-insensitive in the
    warehouse, but a fact's columns come lower-cased (``fact_columns``) while a reference keeps
    the spelling the model wrote: ``Amount_Sum`` is the column ``amount_sum``."""
    folded = {c.lower() for c in known}
    return {r for r in refs if r.lower() not in folded}


def known_source_columns(
    spec: MetricViewSpec,
    base_measures: list,
    implicit_measures: list,
    switch_measures: list,
) -> set[str]:
    """Columns a measure may reference as ``source.<col>``: those base measures, implicit
    measures, dimensions and switch filters read, and the native query's output columns.
    """
    if spec.static_rank_source and not spec.fact_columns:
        # A table's columns are not known (the source passes them through): no column is checked,
        # as for a view whose source is a plain table.
        return set()
    _known_source_cols: set[str] = set()
    for m in base_measures:
        if m.sql_expr:
            _known_source_cols.update(re.findall(r"\bsource\.(\w+)", m.sql_expr))
    # Implicit visual-column measures are, like base measures, a literal
    # physical column (not derived DAX) — confirmed to exist on this table by
    # the DMV query that produced them (column_metadata.py), so they count as
    # a KNOWN column exactly like a base measure's, not something to validate
    # away for lack of independent corroboration.
    for m in implicit_measures:
        if m.sql_expr:
            _known_source_cols.update(re.findall(r"\bsource\.(\w+)", m.sql_expr))
    for d in spec.dimensions:
        _known_source_cols.update(re.findall(r"\bsource\.(\w+)", d["expr"]))
    _known_source_cols.update(spec.fact_columns)  # the native query's output columns
    # An empty set checks nothing: the added columns must not start a check, also when a dimension
    # reads one (calendar_rows' kasal_fact_row), or every measure over the fact would be dropped.
    if not _known_source_cols - set(spec.derived_source_columns):
        _known_source_cols = set()
    if _known_source_cols:
        _known_source_cols.update(
            spec.derived_source_columns
        )  # added by a source query
        # A join's fact key: a dimension that read it may read the dimension's key instead
        # (dimension_tables.read_keys_through_joins), and the fact still has the column.
        for j in spec.joins:
            on = str(j.get("join_on") or j.get("on") or "")
            _known_source_cols.update(re.findall(r"\bsource\.`?(\w+)", on))
    # Also pull columns from FILTER clauses in switch measures
    for m in switch_measures:
        if m.sql_expr:
            for fc_m in re.finditer(r"FILTER\s*\(WHERE\s+([^)]+)\)", m.sql_expr):
                _known_source_cols.update(
                    re.findall(r"\b(\w+)\s*(?:=|<>|!=|IN\b)", fc_m.group(1))
                )
    return _known_source_cols


def drop_phantom_dimensions(
    spec: MetricViewSpec,
    base_measures: list,
    implicit_measures: list,
    dax_measures: list,
    switch_measures: list,
) -> None:
    """Drop the ``source.<column>`` dimensions whose column the fact is not known to have."""
    # Early dimension validation: drop phantom source.column dimensions.
    # Build column set from base measures and FILTER clauses only (not from dimensions
    # themselves — that would be circular self-validation).
    _base_only_cols_early: set[str] = set()
    for m in base_measures + implicit_measures:
        if m.sql_expr:
            _base_only_cols_early.update(re.findall(r"\bsource\.(\w+)", m.sql_expr))
    for m in dax_measures + switch_measures:
        if m.sql_expr:
            for fc_m in re.finditer(r"FILTER\s*\(WHERE\s+([^)]+)\)", m.sql_expr):
                _base_only_cols_early.update(
                    re.findall(r"\b(\w+)\s*(?:=|<>|!=|IN\b)", fc_m.group(1))
                )
    if spec.source_filter:
        _base_only_cols_early.update(
            re.findall(r"\b(\w+)\s*(?:=|<>|!=|IN\b|NOT\s+IN\b)", spec.source_filter)
        )
    # When source_sql is present (inline SQL), ALL columns in the SELECT list are valid
    if spec.source_sql:
        # Extract AS aliases
        for col_m in re.finditer(r"\bAS\s+(\w+)", spec.source_sql, re.IGNORECASE):
            _base_only_cols_early.add(col_m.group(1))
            _base_only_cols_early.add(col_m.group(1).lower())
        # Extract bare column refs from first SELECT (before FROM)
        first_arm = re.split(
            r"\bUNION\b", spec.source_sql, maxsplit=1, flags=re.IGNORECASE
        )[0]
        sel_m = re.match(
            r"\s*SELECT\s+(.*?)\s+FROM\s+", first_arm, re.IGNORECASE | re.DOTALL
        )
        if sel_m:
            for col_part in sel_m.group(1).split(","):
                bare = re.match(r"^\s*(\w+)\s*$", col_part.strip())
                if bare:
                    _base_only_cols_early.add(bare.group(1))
                    _base_only_cols_early.add(bare.group(1).lower())
    # The native query's output columns are the fact's columns: in read mode (the view reads
    # the source layer, so there is no inline source_sql here) they were unknown, and every
    # dimension on a column no measure touches was dropped as a phantom.
    measure_side = set(_base_only_cols_early)
    _base_only_cols_early.update(spec.fact_columns)
    # A joined table's dimension keeps its name: where the fact and a join both offer
    # ``comp_code``, the join's was the one emitted before, and still is.
    joined_names = {
        d["name"]
        for d in spec.dimensions
        if not re.search(r"\bsource\.", str(d.get("expr") or ""))
    }
    # A dimension a range: all window orders by is named by the DAX the window stands for (a
    # removed filter, a replacing filter): a real column of the fact, not a phantom whatever the
    # measures above happen to read. Other windows are not exempt.
    ordered_by = {
        str(spec_["order"])
        for lst in (base_measures, implicit_measures, dax_measures, switch_measures)
        for m in lst
        for spec_ in window_specs.specs(getattr(m, "window_spec", None))
        if spec_.get("range") == "all" and spec_.get("order")
    }
    if _base_only_cols_early and spec.dimensions:
        valid_dims = []
        for d in spec.dimensions:
            if d.get("name") in ordered_by:
                valid_dims.append(d)
                continue
            src_refs = set(re.findall(r"\bsource\.(\w+)", d["expr"]))
            if src_refs:
                unknown_dim_cols = unknown_column_refs(src_refs, _base_only_cols_early)
                if unknown_dim_cols:
                    continue  # phantom dimension — skip
                if (
                    measure_side
                    and not src_refs <= measure_side
                    and d["name"] in joined_names
                ):
                    continue
            valid_dims.append(d)
        spec.dimensions = valid_dims
    _drop_orphan_windows(
        spec, [base_measures, implicit_measures, dax_measures, switch_measures]
    )
    # Each list is emitted in its order: a measure must come after the ones it reads.
    order_by_dependencies(dax_measures)
    order_by_dependencies(switch_measures)


_MEASURE_REF = re.compile(r"\bMEASURE\(\s*`?(\w+)`?\s*\)", re.IGNORECASE)


def _drop_orphan_windows(spec: MetricViewSpec, measure_lists: list[list]) -> None:
    """Take out the window measures whose order dimension is not among the view's
    dimensions, and the measures that read them: a view with such a window does not
    deploy at all. ``prior_year.report_unemitted`` reports them with the reason."""
    dimensions = {str(d.get("name")) for d in spec.dimensions}
    gone: dict[str, str] = {}
    changed = True
    while changed:
        changed = False
        for measures in measure_lists:
            for measure in list(measures):
                window = window_specs.orders(getattr(measure, "window_spec", None))
                reads = {
                    n.lower() for n in _MEASURE_REF.findall(str(measure.sql_expr or ""))
                }
                missing = [o for o in window if o not in dimensions]
                if missing:
                    reason = (
                        f"the view has no dimension {missing[0]} "
                        "for the measure's window to order by"
                    )
                elif reads & set(gone):
                    reason = "uses a window measure that is not in this view"
                else:
                    continue
                measures.remove(measure)
                gone[measure.measure_name.lower()] = reason
                measure.is_translatable = False
                measure.sql_expr = None
                measure.window_spec = None
                measure.skip_reason = reason
                spec.untranslatable.append(measure)
                changed = True
