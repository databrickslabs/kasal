"""The run context a fact table is translated in, and the working set one table carries
through the steps of ``table_processor.process_table``."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from ..data_classes import TableInfo, TranslationResult
from ..table_unflatten import UnflattenPolicy

if TYPE_CHECKING:
    from ..dax_translator import DaxTranslator
    from ..join_detector import JoinDetector


@dataclass
class TableProcessorContext:
    """Bundles all pipeline instance variables needed by process_table."""

    config: dict
    mquery_tables: dict[str, TableInfo]
    translator: DaxTranslator
    join_detector: JoinDetector
    scan_data: dict
    enrichment_joins: dict
    inactive_rels: list[dict]
    unflatten_tables: bool
    llm_config: dict
    calc_groups: list
    inner_dim_joins: bool
    dimension_exclusions: dict
    cross_table_measures: list[TranslationResult]
    filter_warnings: list[str]
    limitations: dict[str, list]
    source_columns: dict[str, list[str]] = field(default_factory=dict)
    # Where a flattened name may be rebuilt (table_unflatten); None: from the flag and config.
    unflatten_policy: UnflattenPolicy | None = None
    # The view's selector parameters the LLM is told about (slicer_parameter_text).
    slicer_parameters: list[dict] = field(default_factory=list)
    # Measures the LLM fallback is not offered (original names, lower case): a what-if
    # parameter's value is decided by its own route (what_if_values.held_from_llm).
    llm_held: frozenset[str] = frozenset()


def unflatten_policy(ctx: TableProcessorContext) -> UnflattenPolicy:
    """The run's unflatten policy; one from the flag and the config when none was given."""
    if ctx.unflatten_policy is None:
        ctx.unflatten_policy = UnflattenPolicy.from_inputs(
            ctx.unflatten_tables, ctx.config
        )
    return ctx.unflatten_policy


@dataclass
class TableBuildState:
    """What the steps of one table's translation read and update, in pipeline order."""

    table_key: str
    table_info: TableInfo
    dax_measures: list[dict]
    base_measures: list[TranslationResult]
    base_names: set[str]
    dimensions: list[dict]
    joins: list[dict]
    fact_joins: list[dict]
    translated: list[TranslationResult] = field(default_factory=list)
    untranslatable: list[TranslationResult] = field(default_factory=list)
    switch_measures: list[TranslationResult] = field(default_factory=list)
    implicit_measures: list[TranslationResult] = field(default_factory=list)
    all_measures: list[TranslationResult] = field(default_factory=list)
    original_to_snake: dict[str, str] = field(default_factory=dict)
    topo_priority: dict[str, int] = field(default_factory=dict)
    cross_table_translated_count: int = 0
    source_filter: str = ""
    source_sql: str = ""
