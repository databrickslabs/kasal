"""Two steps of the pipeline's source-column pass, kept beside it (``pipeline.py``).

* ``note_calc_key_joins``: a join keyed on a calculated column the source view does not
  define is dropped by the join detector; the column's reason is recorded so the drop is
  explained.
* ``guard_combined_views``: a combined view of several facts (``multi_fact_views``) is set
  aside while the facts are bound to the source layer and rebuilt afterwards; its joins and
  dimensions are checked against the source views' known columns like its facts' are. The
  reconciliation loop's healer removed such references after a failed deploy; without the
  loop nothing would, and the combined view failed with UNRESOLVED_COLUMN.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING

from .calc_column_views import plan_calc_columns

if TYPE_CHECKING:
    from .data_classes import MetricViewSpec
    from .pipeline_port import PipelinePort


def note_calc_key_joins(
    pipeline: PipelinePort, table_key: str, spec: MetricViewSpec
) -> None:
    """Record each join keyed on a calculated column the source view does not define.

    The join detector drops such a join without a message. The column's own reason
    (why it was not translated) is recorded here, so the dropped join is explained.
    """
    if not pipeline.source_columns:
        return
    untranslated = {
        c.name: c.comment or "its formula is not translated"
        for c in plan_calc_columns(
            table_key, pipeline.config, pipeline.source_columns.get(table_key) or None
        )
        if c.translation_status != "translated"
    }
    if not untranslated:
        return
    present = {str(j.get("name")) for j in spec.joins}
    for dim, jk in (pipeline.config.get("join_key_map") or {}).items():
        if not isinstance(jk, dict):
            continue
        alias = str(jk.get("alias") or "")
        key = str(jk.get("join_key") or "")
        if key in untranslated and alias and alias not in present:
            notes = pipeline._limitations.get("calculated_column_joins")
            if not isinstance(notes, list):
                notes = pipeline._limitations["calculated_column_joins"] = []
            notes.append(
                {
                    "fact": table_key,
                    "join": alias,
                    "dimension": dim,
                    "column": key,
                    "reason": untranslated[key],
                }
            )


def absent_todo_columns(
    pipeline: PipelinePort,
    views: Mapping[str, str],
    known: Mapping[str, frozenset[str]],
) -> dict[str, frozenset[str]]:
    """``{table key: calculated columns (lower case)}`` its source view leaves as a TODO, for
    each bound view whose columns are NOT ``known`` (a ``SELECT *`` of a table).

    Such a view shows no column list, so nothing could be checked against it; but these
    columns are known not to be there, and a reference to one fails the deploy
    (FIELD_NOT_FOUND / UNRESOLVED_COLUMN). Where the columns are known, they are absent from
    them already, so nothing changes there (or in the loop, which reads every view's columns).
    """
    return {
        key: frozenset(n.lower() for n in names)
        for key, names in pipeline._untranslated_calc_columns().items()
        if names and key in views and key not in known
    }


def guard_combined_views(
    pipeline: PipelinePort,
    emit_specs: dict[str, MetricViewSpec],
    combined: Mapping[str, MetricViewSpec],
) -> dict[str, MetricViewSpec]:
    """``emit_specs`` with each combined view guarded against the known source columns (read
    mode, columns known); unchanged otherwise."""
    binding = pipeline.source_layer_binding
    if not (pipeline.source_columns and combined and binding is not None):
        return emit_specs
    mine = {k: v for k, v in emit_specs.items() if k in combined}
    return {**emit_specs, **pipeline._guard_source_columns(mine, binding.views)}
