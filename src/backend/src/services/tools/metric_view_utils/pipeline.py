"""MetricViewPipeline — orchestrator that ties all modules together.

Ported from the monolith's MetricViewPipeline (lines 5081-6792) with
exact output parity.  Unlike the source monolith (which writes files),
this version returns structured data (dict[str, MetricViewSpec] + stats)
for use as a Kasal tool.

Heavy lifting is delegated to:
  - table_processor.py  (per-table translation pipeline)
  - artifact_cascade.py (cross-table reclassification, grouping, counting)
  - pipeline_tables.py  (phase 0/1 allocation and table collection, generated names)
  - pipeline_slicers.py (selector-measure steps, option slicer_parameters)
  - switch_measure_builder.py, dax_var_chain.py (helpers)
  - pipeline_results.py (serialized results + metadata lint)
"""

from __future__ import annotations

import logging
import re
from collections import Counter
from typing import Any, Unpack

from . import (
    approximation_homes,
    context_removal,
    disconnected_totals,
    helper_measures,
    multi_fact_views,
    pipeline_emission,
    pipeline_slicers,
    pipeline_tables,
    prior_year,
    prior_year_mixed,
    what_if_values,
)
from .artifact_cascade import (
    collect_unassigned,
    cross_table_artifact_cascade,
    group_by_table,
)
from .calc_column_views import translated_calc_names
from .data_classes import MetricViewSpec, TableInfo, TranslationResult
from .dax_translator import DaxTranslator
from .dax_var_chain import extract_divide_args, resolve_var_chain
from .dimension_tables import apply_dimension_tables
from .emitted_measures import report_unemitted, with_writer_reasons
from .join_detector import JoinDetector
from .m_transform_folder import MTransformFolder
from .metadata_generator import MetadataGenerator
from .pbi_parameter_resolver import PbiParameterResolver
from .pipeline_results import build_results
from .pipeline_setup import (
    PipelineOptions,
    check_options,
    initial_limitations,
    merge_enrichment_joins,
    model_table_names,
    normalize_mapping,
)
from .pipeline_spec_steps import (
    clean_unresolved_vars,
    rebuild_comment,
    reclassify_secondary_allocations,
    sanitize_spec_measures,
    table_stats,
    validate_filter_consistency,
)
from .replacing_filters import ReplacingFilter
from .scan_data_parser import raw_m_by_table
from .slicer_parameters import SlicerReport
from .slicer_reoffer import settle_selection
from .source_column_pass import note_calc_key_joins
from .source_column_spelling import spellings
from .source_columns import (
    QUALIFIER,
    known_name_fixes,
    rename_references,
    renamed_columns,
    source_columns_enabled,
    spec_texts,
    view_column_renames,
)
from .source_layer_binding import (
    SourceLayerBinding,
    binding_report_lines,
    read_from_source_layer,
)
from .sourceless_tables import (
    demote_rooted,
    refusals,
    rooted_measures,
    sourceless_tables,
)
from .sql_identifiers import refuse_unresolved_names
from .sql_post_processor import SqlPostProcessor
from .switch_measure_builder import build_switch_measure
from .table_processor import (
    _ARTIFACT_SKIP_KEYWORDS,
    TableProcessorContext,
    process_table,
)
from .table_unflatten import UnflattenPolicy
from .unplaced_measures import collect_unplaced
from .yaml_emitter import emit_yaml

logger = logging.getLogger(__name__)


class MetricViewPipeline:
    """Orchestrate the full MQuery -> UC Metric View generation pipeline.

    Returns structured results (not files). Use emit_yaml/emit_deploy_sql
    to serialize the MetricViewSpec objects.
    """

    _ARTIFACT_SKIP_KEYWORDS = _ARTIFACT_SKIP_KEYWORDS
    # Multi-fact views (multi_fact_views.plan sets both each run): facts and union layout.
    multi_fact_groups: dict[str, list[str]]
    multi_fact_layouts: dict

    # Quick-reject patterns for PBI display-only measures (not worth multi-allocating)
    _PBI_ARTIFACT_PATTERNS = re.compile(
        r"FORMAT\(|_COLOR\b|ISBLANK\(.*BLANK\(\)|SELECTEDVALUE\(|ISFILTERED\(",
        re.IGNORECASE,
    )

    def __init__(
        self,
        mapping: list[dict],
        mquery_tables: dict[str, TableInfo],
        config: dict | None = None,
        **options: Unpack[PipelineOptions],
    ):
        check_options(type(self).__name__, options)
        relationships = options.get("relationships")
        self.mapping = what_if_values.rewrite(mapping, config, relationships)
        normalize_mapping(mapping)
        self.mquery_tables = mquery_tables
        self.config = config or {}
        self._init_sources(options)
        self.llm_config = options.get("llm_config") or {}
        self._inactive_rels: list[dict] = options.get("inactive_relationships") or []
        self._limitations: dict[str, Any] = initial_limitations(
            self._inactive_rels, options, self.config
        )
        # Calculation groups (Agent 8)
        self._calc_groups = self.config.get("calculation_groups", [])
        self._init_translator(relationships)
        self.join_detector = JoinDetector(
            mquery_tables, config=self.config, source_columns=self.source_columns
        )
        # Auto-enrichment joins from PBI relationships merged into the configured ones.
        self._enrichment_joins = merge_enrichment_joins(
            self.config.get("enrichment_joins", {}),
            options.get("relationships_enrichment"),
        )
        self._dimension_exclusions = self.config.get("dimension_exclusions", {})
        self._measure_metadata = self.config.get("measure_metadata", {})
        self._comment_overrides = self.config.get("comment_overrides", {})
        self._dimension_metadata = self.config.get("dimension_metadata", {})
        self._dimension_order = self.config.get("dimension_order", {})
        self._init_run_state()
        self._init_helpers()

    def _init_sources(self, options: PipelineOptions) -> None:
        """What the views read: the source-layer columns, the scan, the M and the unflatten
        policy."""
        # Real columns of the source-layer views. They describe what a metric view reads, so
        # they are used only in read mode (see source_columns.py).
        self.source_columns: dict[str, list[str]] = (
            dict(options.get("source_columns") or {})
            if read_from_source_layer(self.config)
            and source_columns_enabled(self.config)
            else {}
        )
        # Their types, under the same condition: a join of a number to a text (dimension_tables).
        self.source_column_types: dict[str, dict[str, str]] = (
            dict(options.get("source_column_types") or {})
            if self.source_columns
            else {}
        )
        self.inner_dim_joins = options.get("inner_dim_joins", False)
        self.scan_data = options.get("scan_data") or {}
        mquery_expressions = options.get("mquery_expressions")
        # Raw Power Query M per table (physical-name resolution, Gaps 1-3).
        self._mquery_expressions: dict[str, str] = raw_m_by_table(
            mquery_expressions, self.scan_data, self.config
        )
        # Columns exposed under another name (source_columns.py): the DDL and the YAML share it.
        # Not from the config's M: the loop's first pass would rename, and its probe then read
        # the new names; the columns read off the DDL rename instead (pipeline_run).
        self.column_renames: dict[str, dict[str, str]] = view_column_renames(
            self.source_columns, mquery_expressions
        )
        # Calculated columns translated into their source view (calc_column_views); computed
        # once, because the fact columns, the view and the guard all read the same answer.
        self._translated_calc: dict[str, list[str]] | None = None
        self.unflatten_tables = options.get("unflatten_tables", False)
        self.unflatten_policy = UnflattenPolicy.from_inputs(
            self.unflatten_tables, self.config
        )

    def _init_translator(self, relationships: list[dict] | None) -> None:
        """The DAX translator, told the model's relationships and tables."""
        self.translator = DaxTranslator(config=self.config)
        self.translator.set_model_relationships(relationships or [])
        # The model's tables: the loaded ones and the ends of every relationship. A measure
        # that reads a column of any other table is not translated (dax_translator).
        self.translator.set_model_tables(
            model_table_names(self.mquery_tables, self.config, relationships)
        )
        self._model_relationships: list[dict] = relationships or []
        self._rooted: dict[str, str] = {}  # measures on a table with no source
        # (home table, measure) for each measure in no view, with its reason
        self.unplaced: list[tuple[str, TranslationResult]] = []
        self._slicer = SlicerReport()  # selector measures' outcome (slicer_parameters)

    def _init_run_state(self) -> None:
        """What a run produces, empty until run() and emit_all_yaml() fill it."""
        self.stats: dict[str, dict] = {}
        self.cross_table_measures: list[TranslationResult] = []
        self._filter_warnings: list[str] = []
        self.all_specs: dict[str, MetricViewSpec] = {}
        # The measures the emitted YAML caveats for a replacing CALCULATE filter, as
        # (view, measure, finding); set by emit_all_yaml. The report reads these: the view
        # emitted can differ from the one the report would otherwise see (read mode).
        self.replacing_rows: list[tuple[str, str, ReplacingFilter]] = []
        # Source-layer views (set by emit_all_yaml) and what read mode did with them.
        self.source_layer_views: dict | None = None
        self.source_layer_binding: SourceLayerBinding | None = None
        # Joins removed for lack of a Unity Catalog source (set by emit_all_yaml).
        self._unresolvable_join_gaps: list[dict[str, object]] = []
        # The YAML the last emit_all_yaml wrote, by table key (read by the answer's notes).
        self.emitted_yaml: dict[str, str] = {}
        self._allocation_report: dict | None = None
        # Cross-fact combined sources (cross_table_source_planner), keyed by view key.
        self.combined_sources: dict = {}

    def _init_helpers(self) -> None:
        """Pipeline helper instances."""
        self.metadata_gen = MetadataGenerator(
            column_metadata=self.config.get("column_metadata", {}),
            measure_metadata=self._measure_metadata,
            dimension_metadata=self._dimension_metadata,
            comment_overrides=self._comment_overrides,
            dimension_exclusions=self._dimension_exclusions,
            dimension_order=self._dimension_order,
            name_prefixes_to_strip=tuple(self.config.get("name_prefixes_to_strip", ())),
        )
        self.sql_post_processor = SqlPostProcessor(
            unflatten_tables=self.unflatten_tables,
            unflatten_policy=self.unflatten_policy,
            expand_re_version=bool(
                self.config.get("parameter_defaults", {}).get("RE_Version_ranges")
            ),
        )
        self.m_transform_folder = MTransformFolder()
        self.pbi_parameter_resolver = PbiParameterResolver(
            parameter_defaults=self.config.get("parameter_defaults"),
        )

    def run(self) -> dict[str, MetricViewSpec]:
        """Execute the full pipeline and return specs per fact table.

        Returns:
            Dict mapping fact_table_key -> MetricViewSpec
        """
        # Prior-year measures are translated without their year shift and get it back
        # as a window at the end (prior_year.py).
        if self.config.get("refuse_sourceless_measures", True):
            self._rooted = rooted_measures(
                self.mapping, sourceless_tables(self.mquery_tables)
            )
        prior_year_mixed.split_mixed_shifts(self.mapping, self.config)
        prior_year.take_out_shifts(self.mapping, self.config)
        # A total over a table with no relationship to the rest of the measure is a constant
        # column of the fact's source (disconnected_totals.py).
        disconnected_totals.take_out(
            self.mapping, self.mquery_tables, self._model_relationships, self.config
        )
        pipeline_tables.allocate_by_columns(self)
        pipeline_slicers.rehome_slicer_measures(self)
        approximation_homes.rehome_in(self)
        prior_year.follow_base_measures(self.mapping)
        measure_groups = self._group_by_table()

        # Phase 1: Process all tables and collect specs
        self.all_specs = {}
        pipeline_tables.process_fact_tables(self, measure_groups)
        pipeline_tables.promote_measure_driven_facts(self, measure_groups)
        pipeline_tables.process_scan_only_tables(self, measure_groups)

        # Phase 2: Cross-table artifact cascade
        self._cross_table_artifact_cascade(self.all_specs)
        reclassify_secondary_allocations(
            self.all_specs, self.mapping, MetricViewPipeline._ARTIFACT_SKIP_KEYWORDS
        )
        pipeline_tables.resolve_generated_table_names(self)
        # The physical-name pass can write a Power Query's inner name; the view has its own.
        for table_key, spec in self.all_specs.items():
            self._rename_fact_references(table_key, spec)
        prior_year_mixed.drop_unused_helpers(self.all_specs, self.mapping)
        self._rebuild_comments()
        self._collect_stats()

        # Handle unassigned measures
        unassigned = measure_groups.get("__unassigned__", [])
        if unassigned:
            self._collect_unassigned(unassigned)

        self._plan_cross_table_specs()
        multi_fact_views.plan(self)  # option multi_fact_views (default off: no-op)
        windowed = prior_year.add_windows(self.all_specs, self.mapping, self.config)
        if windowed:
            self._limitations["prior_year_windows"] = windowed
        # Context removal (ALL / REMOVEFILTERS) and replacing filters become range: all windows
        # once the views have their dimensions (context_removal.py).
        for key in context_removal.place_windows(self.all_specs):
            rebuild_comment(self.all_specs[key])
        # A share of a total: the ratio of a measure and its range-all helper (share_of_total.py).
        for key in helper_measures.add_helpers(self):
            rebuild_comment(self.all_specs[key])
        unwritten = report_unemitted(
            self.all_specs, with_writer_reasons(self._written_yaml)
        )
        if unwritten:
            self._limitations["measures_not_written"] = unwritten
        pipeline_slicers.record_slicer_report(self)
        # Every measure in no view gets its reason (unplaced_measures.py).
        self.unplaced = collect_unplaced(
            measure_groups,
            self.all_specs,
            self.mquery_tables,
            self._rooted,
            self.translator,
        )
        if self.unplaced:
            self._limitations["measures_on_no_view"] = dict(
                Counter(table for table, _ in self.unplaced)
            )
        return self.all_specs

    # ── Run phases (each step of run(), in execution order) ───────────

    def _rebuild_comments(self) -> None:
        """Phase 2c: Rebuild YAML comment blocks to reflect updated skip_reasons."""
        for spec in self.all_specs.values():
            comment_override = self._comment_overrides.get(spec.fact_table_key)
            if comment_override:
                spec.comment = comment_override
            else:
                rebuild_comment(spec)

    def _collect_stats(self) -> None:
        """Phase 3: emit each spec once to collect its per-table statistics."""
        # Phase 3: Collect stats (no file I/O in Kasal — emit is done by caller)
        for table_key, spec in self.all_specs.items():
            yaml_content = self._written_yaml(table_key, spec)
            self.stats[table_key] = table_stats(spec, yaml_content)

    def _written_yaml(
        self, table_key: str, spec: MetricViewSpec, dropped: dict | None = None
    ) -> str:
        return emit_yaml(
            spec,
            measure_metadata=self._measure_metadata.get(table_key, {}),
            dimension_metadata=self._dimension_metadata.get(table_key, {}),
            dimension_order=self._dimension_order.get(table_key),
            percentage_multiplier_patterns=self.config.get(
                "percentage_multiplier_patterns"
            ),
            pbi_format_strings=self.config.get("measure_format_strings"),
            dropped=dropped,
        )

    def _plan_cross_table_specs(self) -> None:
        """Cross-fact measures: same-grain UNION combined sources (reconciliation-gated)."""
        # Cross-fact measures (span 2 facts): build same-grain UNION combined
        # sources and translate them via the normal path — but ONLY when
        # reconciliation is active to validate the numbers (see
        # cross_table_source_planner). Off → leave them collected, as before.
        if self.config.get("reconciliation_active") and self.config.get(
            "cross_table_union_sources", False
        ):
            try:
                from .cross_table_source_planner import plan_cross_table_sources

                _xspecs, _xlims = plan_cross_table_sources(self)
                for _k, _spec in _xspecs.items():
                    self.all_specs[_k] = _spec
                if self.combined_sources:
                    # The reconciliation mapping binds each combined view to one of its facts.
                    self._limitations["combined_views"] = {
                        k: list(cs.facts) for k, cs in self.combined_sources.items()
                    }
                if _xlims:
                    self._limitations.setdefault("cross_table_deferred", []).extend(
                        _xlims
                    )
            except Exception as e:  # noqa: BLE001 — never break generation
                logger.warning(
                    "[MetricViewPipeline] cross-table planning skipped: %s", e
                )

    # ── _process_table() — delegates to table_processor module ────────

    def _view_tables(self) -> set[str]:
        """The tables that get a view: facts with a source and mapping-only tables."""
        keys = {
            k for k, t in self.mquery_tables.items() if t.is_fact and t.source_table
        }
        return keys | set((self.config.get("mapping_only_tables") or {}).keys())

    def _process_table(
        self, table_key: str, table_info: TableInfo, dax_measures: list[dict]
    ) -> MetricViewSpec:
        plan = pipeline_slicers.slicer_plan(self, table_key, dax_measures)
        if plan is not None:
            dax_measures = plan.process_rows
        ctx = TableProcessorContext(
            config=self.config,
            # With the calculated columns the views define: the LLM's checks read them too.
            source_columns=self._exposed_columns(),
            mquery_tables=self.mquery_tables,
            translator=self.translator,
            join_detector=self.join_detector,
            scan_data=self.scan_data,
            enrichment_joins=self._enrichment_joins,
            inactive_rels=self._inactive_rels,
            unflatten_tables=self.unflatten_tables,
            unflatten_policy=self.unflatten_policy,
            llm_config=self.llm_config,
            calc_groups=self._calc_groups,
            inner_dim_joins=self.inner_dim_joins,
            dimension_exclusions=self._dimension_exclusions,
            cross_table_measures=self.cross_table_measures,
            filter_warnings=self._filter_warnings,
            limitations=self._limitations,
            slicer_parameters=plan.public_parameters() if plan is not None else [],
            llm_held=what_if_values.held_from_llm(dax_measures),
        )
        # The calculated columns translated into this table's view: joins may key on them.
        table_info.calc_view_columns = list(
            self._translated_calc_names().get(table_key, [])
        )
        spec = process_table(
            table_key,
            table_info,
            dax_measures,
            ctx,
            build_switch_measure_fn=self._build_switch_measure,
            resolve_var_chain_fn=MetricViewPipeline._resolve_var_chain,
            extract_divide_args_fn=MetricViewPipeline._extract_divide_args_static,
            clean_unresolved_vars_fn=clean_unresolved_vars,
            validate_filter_consistency_fn=validate_filter_consistency,
        )
        sanitize_spec_measures(spec, self._filter_warnings)
        if demote_rooted(spec, self._rooted, refusals(self.mquery_tables)):
            self._limitations["sourceless_measures"] = dict(self._rooted)
        self._rename_fact_references(table_key, spec)
        note_calc_key_joins(self, table_key, spec)
        from .join_columns import add_join_key_dimensions

        spec.fact_columns = self._fact_columns(table_key, table_info)
        for name, reason in refuse_unresolved_names(spec).items():
            self._filter_warnings.append(f"{spec.fact_table_key}: {name}: {reason}")
        spec.column_spellings = spellings(self._exposed_columns().get(table_key, []))
        if plan is not None:
            settle_selection(
                plan,
                spec,
                self.translator,
                self._slicer,
                ctx,
                table_key,
                table_info,
                resolve_var_chain_fn=MetricViewPipeline._resolve_var_chain,
                extract_divide_args_fn=MetricViewPipeline._extract_divide_args_static,
            )
        joined = apply_dimension_tables(
            spec,
            config=self.config,
            mquery_tables=self.mquery_tables,
            source_columns=renamed_columns(self.source_columns, self.column_renames),
            source_types=self.source_column_types,
            read_mode=read_from_source_layer(self.config),
            fold=self.join_detector.fold_period_dimensions,
        )
        if joined.notes:
            self._limitations.setdefault("dimension_tables", {})[
                table_key
            ] = joined.notes
        add_join_key_dimensions(
            spec, self._dimension_exclusions.get(table_key, ()), joined.through
        )
        return spec

    def _fact_columns(self, table_key: str, table_info: TableInfo) -> list[str]:
        """The fact's columns: the source view's real ones when they are known (read mode),
        else the native query's select list (``known_fact_columns``)."""
        from .join_columns import known_fact_columns

        known = self.source_columns.get(table_key)
        if known:
            names = renamed_columns({table_key: known}, self.column_renames)[table_key]
            names = names + self._translated_calc_names().get(table_key, [])
            return sorted({c.lower() for c in names})
        return known_fact_columns(table_info)

    def _exposed_columns(self) -> dict[str, list[str]]:
        """The source views' real columns (renamed), plus the calculated columns each view
        defines (read mode)."""
        exposed = renamed_columns(self.source_columns, self.column_renames)
        for key, names in self._translated_calc_names().items():
            if key in exposed:  # the view's real columns, plus the ones it now defines
                exposed[key] = exposed[key] + names
        return exposed

    def _translated_calc_names(self) -> dict[str, list[str]]:
        """``{table key: calculated columns translated into its source view}`` (read mode)."""
        if self._translated_calc is None:
            self._translated_calc = translated_calc_names(
                self.config, self.source_columns
            )
        return self._translated_calc

    def _rename_fact_references(self, table_key: str, spec: MetricViewSpec) -> None:
        """The fact's references (``source.<col>``) use the names its source view has: a
        renamed column's new name, and the view's spelling where only that differs."""
        renames = dict(self.column_renames.get(table_key) or {})
        known = self.source_columns.get(table_key)
        if known:
            exposed = renamed_columns({table_key: known}, self.column_renames)[
                table_key
            ]
            renames.update(known_name_fixes(spec_texts(spec), QUALIFIER, exposed))
        if not renames:
            return
        for dim in spec.dimensions:
            dim["expr"] = rename_references(
                str(dim.get("expr") or ""), QUALIFIER, renames
            )
        for measure in spec.measures:
            if measure.sql_expr:
                measure.sql_expr = rename_references(
                    measure.sql_expr, QUALIFIER, renames
                )
        for join in spec.joins:
            for field_name in ("join_on", "on"):
                if join.get(field_name):
                    join[field_name] = rename_references(
                        str(join[field_name]), QUALIFIER, renames
                    )

    # ── Delegates to artifact_cascade module ─────────────────────────

    def _cross_table_artifact_cascade(
        self, all_specs: dict[str, MetricViewSpec]
    ) -> None:
        cross_table_artifact_cascade(
            all_specs, self.mapping, self._PBI_ARTIFACT_PATTERNS
        )

    def _group_by_table(self) -> dict[str, list[dict]]:
        return group_by_table(
            self.mapping,
            self._PBI_ARTIFACT_PATTERNS,
            self.mquery_tables,
            self.config,
            self.scan_data,
        )

    def _collect_unassigned(self, measures: list[dict]) -> None:
        collect_unassigned(
            measures, self.translator, self.cross_table_measures, self.stats
        )

    # ── SWITCH and DAX-VAR helpers (switch_measure_builder.py, dax_var_chain.py)

    def _build_switch_measure(
        self,
        defn: dict,
        join_alias: str | None = None,
        join_col: str | None = None,
        filter_sets: dict | None = None,
    ) -> TranslationResult:
        """Build a TranslationResult from a SWITCH decomposition definition."""
        return build_switch_measure(
            defn, self.config, join_alias, join_col, filter_sets
        )

    @staticmethod
    def _resolve_var_chain(dax: str) -> str:
        """Resolve chained VAR assignments up to 5 levels deep (dax_var_chain.py)."""
        return resolve_var_chain(dax)

    @staticmethod
    def _extract_divide_args_static(raw: str) -> tuple[int, int, str, str] | None:
        """Return (start, end, numerator, denominator) of the first DIVIDE(...) in *raw*."""
        return extract_divide_args(raw)

    # ── Serialization ─────────────────────────────────────────────────────

    def get_results(self) -> dict:
        """Return pipeline results as a serializable dict."""
        results = build_results(self)
        if self.source_layer_binding is not None:
            notes = binding_report_lines(self.source_layer_binding)
            results["migration_report"] = "\n".join(
                [results.get("migration_report", ""), *notes]
            )
        return results

    def _record_source_gaps(self) -> None:
        """Gaps the YAML does not show, for ``limitations`` and the report:
        dimension joins dropped for lack of a safe source, and Power Query
        type conversions the views do not apply."""
        dropped = [*self.join_detector.dropped_dims, *self._unresolvable_join_gaps]
        if dropped:
            self._limitations["dropped_dimension_joins"] = list(dropped)
        if (
            self.join_detector.left_out_columns
        ):  # read mode: not in the known source view
            self._limitations["dimension_columns_not_in_source_view"] = dict(
                self.join_detector.left_out_columns
            )
        kept = self.unflatten_policy.report()
        if kept:
            self._limitations["unflatten_kept"] = kept
        type_changes = {
            name: info.type_changes
            for name, info in self.mquery_tables.items()
            if info.type_changes
        }
        if type_changes:
            self._limitations["type_conversions_not_applied"] = type_changes

    # ── Emitting (pipeline_emission.py) ───────────────────────────────────

    @staticmethod
    def _resolve_placeholders_in_spec(
        spec: MetricViewSpec, catalog: str, schema: str
    ) -> None:
        """Substitute any surviving {catalog}/{schema} tokens in a spec's sources."""
        pipeline_emission.resolve_placeholders_in_spec(spec, catalog, schema)

    def _infer_source_catalog(self) -> "str | None":
        """The model's dominant SOURCE catalog, from the specs' 3-level sources."""
        return pipeline_emission.infer_source_catalog(self.all_specs)

    @staticmethod
    def _qualify_source_catalog(
        spec: MetricViewSpec, default_src_catalog: "str | None"
    ) -> None:
        """Prepend the inferred source catalog to a 2-part (``schema.table``) source."""
        pipeline_emission.qualify_source_catalog(spec, default_src_catalog)

    def _untranslated_calc_columns(self) -> dict[str, frozenset[str]]:
        """The calculated columns that stay a TODO (pipeline_emission)."""
        return pipeline_emission.untranslated_calc_columns(self)

    def _guard_source_columns(
        self, bound: dict[str, MetricViewSpec], views: dict[str, str]
    ) -> dict[str, MetricViewSpec]:
        """Drop what reads a column a bound view does not have (pipeline_emission)."""
        return pipeline_emission.guard_source_columns(self, bound, views)

    def emit_all_yaml(
        self, catalog: str = "main", schema: str = "default"
    ) -> dict[str, str]:
        """Emit YAML for all specs. Returns dict[table_key -> yaml_string].

        Also builds the source-layer views (``source_layer_views``). In read mode
        (``read_from_source_layer``) each metric view is emitted against those views;
        otherwise the raw bindings are kept, as before.
        """
        return pipeline_emission.emit_all_yaml(self, catalog, schema)

    def emit_all_sql(
        self, catalog: str = "main", schema: str = "default"
    ) -> dict[str, str]:
        """Emit deploy SQL for all specs. Returns dict[table_key -> sql_string]."""
        return pipeline_emission.emit_all_sql(self, catalog, schema)
