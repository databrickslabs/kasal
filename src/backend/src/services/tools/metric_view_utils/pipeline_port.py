"""The part of ``MetricViewPipeline`` that the pipeline's helper modules read and write.

The helpers (multi-fact views and their builder, the cross-table source planner, the results
assembly, the source-column pass, the table-collection and selector-measure steps, the YAML and
SQL emission) take the pipeline as an argument and work on its state. They
used to import ``MetricViewPipeline`` for the annotation, while ``pipeline`` imports them: each
annotation closed a loop. This protocol is the contract they use; ``MetricViewPipeline``
satisfies it structurally. This module imports no pipeline code.
"""

from __future__ import annotations

from typing import Protocol

from .data_classes import MetricViewSpec, TableInfo, TranslationResult
from .metadata_generator import MetadataGenerator
from .replacing_filters import ReplacingFilter
from .slicer_report import SlicerReport
from .source_layer_binding import SourceLayerBinding
from .table_unflatten import UnflattenPolicy


class PipelinePort(Protocol):
    """State and per-table steps of a ``MetricViewPipeline`` run, as the helpers use them."""

    mapping: list[dict]
    mquery_tables: dict[str, TableInfo]
    config: dict
    llm_config: dict
    scan_data: dict
    source_columns: dict[str, list[str]]
    all_specs: dict[str, MetricViewSpec]
    stats: dict[str, dict]
    unplaced: list[tuple[str, TranslationResult]]
    cross_table_measures: list[TranslationResult]
    replacing_rows: list[tuple[str, str, ReplacingFilter]]
    combined_sources: dict
    multi_fact_groups: dict[str, list[str]]
    multi_fact_layouts: dict
    source_layer_binding: SourceLayerBinding | None
    source_layer_views: dict | None
    column_renames: dict[str, dict[str, str]]
    emitted_yaml: dict[str, str]
    metadata_gen: MetadataGenerator
    unflatten_policy: UnflattenPolicy
    _limitations: dict[str, object]
    _allocation_report: dict | None
    _slicer: SlicerReport
    _enrichment_joins: dict
    _model_relationships: list[dict]
    _inactive_rels: list[dict]
    _mquery_expressions: dict[str, str]
    _filter_warnings: list[str]
    _dimension_metadata: dict
    _measure_metadata: dict
    _unresolvable_join_gaps: list[dict[str, object]]

    def _written_yaml(
        self, table_key: str, spec: MetricViewSpec, dropped: dict | None = None
    ) -> str: ...

    def _process_table(
        self, table_key: str, table_info: TableInfo, dax_measures: list[dict]
    ) -> MetricViewSpec: ...

    def _exposed_columns(self) -> dict[str, list[str]]: ...

    def _view_tables(self) -> set[str]: ...

    def _untranslated_calc_columns(self) -> dict[str, frozenset[str]]: ...

    def _guard_source_columns(
        self, bound: dict[str, MetricViewSpec], views: dict[str, str]
    ) -> dict[str, MetricViewSpec]: ...

    def _record_source_gaps(self) -> None: ...

    def _plan_cross_table_specs(self) -> None: ...

    def _translated_calc_names(self) -> dict[str, list[str]]: ...

    def _infer_source_catalog(self) -> str | None: ...

    @staticmethod
    def _resolve_placeholders_in_spec(
        spec: MetricViewSpec, catalog: str, schema: str
    ) -> None: ...

    @staticmethod
    def _qualify_source_catalog(
        spec: MetricViewSpec, default_src_catalog: str | None
    ) -> None: ...
