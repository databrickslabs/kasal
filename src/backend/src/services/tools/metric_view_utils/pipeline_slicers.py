"""The selector-measure steps of a ``MetricViewPipeline`` run (option ``slicer_parameters``).

Before the measures are grouped by view, ``rehome_slicer_measures`` moves a selector measure
held by a table with no view to the view its DAX reads. Each view's ``slicer_plan`` rewrites
the selector reads of its measures. ``record_slicer_report`` lists the outcome of every
selector measure in the run's limitations. Each step takes the pipeline as a
``PipelinePort`` and does nothing when the option is off.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from . import approximation_homes
from .slicer_parameters import (
    SlicerScope,
    ViewSlicerPlan,
    connected_tables,
    plan_view,
    rehome_candidates,
    slicer_parameters_enabled,
    unplaced_candidates,
)
from .utils import to_snake_case

if TYPE_CHECKING:
    from .pipeline_port import PipelinePort


def slicer_plan(
    pipeline: PipelinePort, table_key: str, dax_measures: list[dict]
) -> ViewSlicerPlan | None:
    """The selection plan of one view (option ``selection_measures``); None when it is off.
    With no relationships, no selector can be told from a column: only the tests of the
    query's filters are planned."""
    if not slicer_parameters_enabled(pipeline.config):
        return None
    # A selector filters this view only through relationships that reach its fact.
    connected = connected_tables(
        pipeline._model_relationships + pipeline._inactive_rels, reaching={table_key}
    )
    llm = bool((pipeline.llm_config or {}).get("use_llm_fallback"))
    mode = (pipeline.llm_config or {}).get("translation_mode", "llm_first")
    taken = {
        to_snake_case(str(row["measure_name"]))
        for row in pipeline.mapping
        if row.get("measure_name")
    }
    scope = SlicerScope(
        connected=connected,
        taken_names=taken,
        llm_enabled=llm,
        trivial_only=llm and mode == "llm_first",
        fact_keys=pipeline._view_tables(),
        **approximation_homes.slicer_kwargs(pipeline, table_key),
    )
    return plan_view(table_key, dax_measures, pipeline.mapping, scope)


def rehome_slicer_measures(pipeline: PipelinePort) -> None:
    """Config ``slicer_parameters``: a selector measure held by a table with no view moves
    to the view its DAX reads, before the measures are grouped by view."""
    if not slicer_parameters_enabled(pipeline.config):
        return
    connected = connected_tables(
        pipeline._model_relationships + pipeline._inactive_rels,
        reaching=pipeline._view_tables(),
    )
    rehome_candidates(pipeline.mapping, pipeline._view_tables(), connected)


def record_slicer_report(pipeline: PipelinePort) -> None:
    """Outcome of every selector measure of the run, for the run's limitations."""
    if not slicer_parameters_enabled(pipeline.config):
        return
    connected = connected_tables(
        pipeline._model_relationships + pipeline._inactive_rels,
        reaching=pipeline._view_tables(),
    )
    report = pipeline._slicer
    placed = set(report.best)
    for name in unplaced_candidates(pipeline.mapping, connected, placed):
        report.record(name, "declined", "no metric view carries the measure's table")
    if report.best:
        pipeline._limitations["slicer_parameters"] = report.as_dict()
