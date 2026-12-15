"""Data classes used across the metric-view generation pipeline."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Callable

# A DaxTranslator pattern handler: (match, dax, table_key) -> (sql | None, skip_reason)
TranslateFn = Callable[..., tuple["str | None", str]]


@dataclass
class TranslationResult:
    """Result of translating a single DAX measure to SQL."""

    measure_name: str  # snake_case
    original_name: str  # PBI name
    sql_expr: str | None  # SQL or None if untranslatable
    is_translatable: bool
    skip_reason: str
    dax_expression: str
    confidence: str
    category: str  # "single_table" | "cross_table" | "unassigned" | "base"
    # UC Metric View window: one spec {order, range, offset?, semiadditive?}, or the list
    # of specs a to-date total needs (see window_specs.py).
    window_spec: dict | list[dict] | None = None
    # CALCULATE filters that remove the query's context (ALL / REMOVEFILTERS): one
    # {table, column?, level?} per removed target. Placed as windows by context_removal.
    removed_context: list = field(default_factory=list)
    # The DAX had a KEEPFILTERS (unwrapped above): its filter intersects the query's, which the
    # aggregate's own predicate already does, so it is not a replacing filter (no window, no caveat).
    keep_filters: bool = False
    # Translation provenance/quality label from the LLM-first translator's
    # 7-category framework (translatable_direct | composed | filtered |
    # architecture_change | display_layer | unsupported | out_of_scope).
    # Distinct from `category`, which drives yaml_emitter output routing — never
    # overload category with this. Reporting/telemetry only.
    dax_class: str | None = None
    # How many OTHER measures reference this one (DAX dependency in-degree).
    # Surfaced on TODOs + the UCMV overview so reviewers prioritize high-impact
    # gaps. Populated from config['measure_usage']; measure→measure refs only
    # (not dashboard/visual usage). 0 = nothing references it.
    referenced_by: int = 0
    # The LLM's one-line justification for the translation (or the decline
    # reason). Surfaced as a provenance comment on the emitted measure so a
    # reviewer sees HOW/WHY each best-effort measure was produced. Reporting only.
    explanation: str | None = None
    # Business-usage signal (PROP-8): which report page(s)/visual(s) actually
    # draw or filter on this measure, e.g. [{"page": "OTC Scorecard",
    # "visual_type": "pivotTable", "role": "drawn"}]. Populated from
    # `visual_usage_annotator.annotate_visual_usage` (config['visual_usage_index'],
    # itself from `services.powerbi.visual_usage.derive_visual_usage_index`) —
    # an EMPTY list means "no visual reference found," not "not yet checked";
    # distinct from `referenced_by`, which is measure→measure DAX in-degree,
    # not dashboard usage.
    used_in_visuals: list = field(default_factory=list)
    # Page filters every page drawing this measure shares (report scope →
    # config ``page_filters_by_measure``): the mapping draft's ``extra_filter``.
    page_filters: list = field(default_factory=list)
    # INDIRECT visual usage: this measure is not drawn/filtered in a visual
    # itself, but a measure that IS uses it (transitively) in its DAX. Each
    # entry [{"page", "visual_type", "role", "via"}] mirrors `used_in_visuals`
    # plus `via` = the ORIGINAL name of the visual-placed measure whose
    # dependency chain reaches this one. Populated by
    # `visual_usage_annotator.annotate_indirect_visual_usage` after the direct
    # pass, by walking `dependency_graph` adjacency. Kept SEPARATE from
    # `used_in_visuals` so direct vs inherited usage stays distinguishable
    # (a sub-KPI feeding a slicer KPI still matters, but differently).
    indirect_visual_usage: list = field(default_factory=list)
    # PBI-reconciliation provenance (priority 3): how this measure's SQL was
    # derived from the PBI side, ONLY set for switch/fx-resolved measures
    # (`switch_decomposition.py`/`custom_function_resolution.py` — see their
    # entry dicts' `pbi_kind`/`pbi_sources`/`pbi_operator` keys, threaded
    # through by `pipeline.py`'s `_build_switch_measure`). None for an
    # ordinarily-translated measure — `pbi_ucmv_mapping.py` treats that as
    # `pbi_kind="direct"` against `original_name` itself, the correct default
    # for the vast majority of measures, without needing it stamped here.
    # pbi_kind: "direct" | "composite" | "dimension_conditional" | None.
    pbi_kind: str | None = None
    # Tables whose CALCULATE predicate was left out of the DAX before translation: they have
    # no active relationship path to the fact, so Power BI does not filter the fact with them
    # (``filter_reach.drop_non_filtering_filters``). Named in the measure's comment.
    dropped_filter_tables: tuple[str, ...] = ()
    # Plain measure-name strings for a switch resolution (e.g. ["ACT", "BP"]),
    # or {"kind": "raw_column", "table", "column", "value_column",
    # "filter_value"} dicts for an fx_* code-filtered EAV resolution — never
    # a mix within one list.
    pbi_sources: list = field(default_factory=list)
    pbi_operator: str | None = None  # "passthrough" | "add" | "subtract" | "divide"
    # Set on a prior-year helper measure (prior_year_mixed.py): the name of the Power BI
    # measure whose shifted call it holds. A helper has no Power BI measure of its own, so
    # reconciliation does not compare it.
    helper_of: str | None = None
    # What-if parameter fixed at a supplied value (what_if_values.py): the note the comment carries.
    what_if_note: str = ""
    # How the measure's value differs from its Power BI measure, as the measure states it
    # (stated_differences.py). "" when it is not known to differ: a rank over a dimension, a fixed
    # what-if value and a window that is correct only at its grain set it.
    stated_difference: str = ""
    # The measure is the closest form the view can hold, not an exact translation (option
    # ``approximations``, approximations.py): what differs from the DAX, in one line. "" otherwise.
    # Set only where no exact or stated-difference translation exists; counted apart from both.
    approximation: str = ""
    # A review draft (review_drafts.py): the SQL an LLM answer proposed and a guard refused, for a
    # reviewer to copy in by hand. {"sql", "note", "objection"}; None when there is none. Never a
    # translation: nothing reads it to place a measure or to count one.
    review_draft: dict | None = None


@dataclass
class TableInfo:
    """Structure extracted from a single MQuery transpiled SQL."""

    table_name: str  # PBI table name
    source_table: str  # Databricks 3-level name from FROM clause
    aggregate_columns: list[dict]  # [{name, source_col}]
    group_by_columns: list[str]  # column names from GROUP BY
    calculated_columns: list[dict]  # [{name, expr}]
    is_fact: bool  # True if has aggregate columns
    full_sql: str  # original transpiled SQL
    raw_transpiled_sql: str = ""  # full transpiled SQL for scan enrichment
    dim_source_tables: dict[str, str] = field(default_factory=dict)
    static_filters: list[str] = field(default_factory=list)
    # S4: full SQL captured verbatim from a `Value.NativeQuery(<src>, "<SQL>")`
    # source in the table's Power Query M. The transpiled SQL discards the native
    # query's derived columns (`TO_DATE(...) fiscper_date`, window functions),
    # CASE remaps and WHERE filters and keeps only the FROM table, so downstream
    # (source-SQL emission) should prefer this over `SELECT * FROM <source_table>`
    # when present. Empty when the source is not a native query.
    native_query_sql: str = ""
    # S5: M transform steps (Table.Distinct, Table.Combine appended rows,
    # Table.Group, buffer/cross-table Table.SelectRows) that could not be
    # translated deterministically to SQL. Surfaced as `-- TODO:` notes in the
    # emitted source so a step is never silently dropped.
    transform_todos: list[str] = field(default_factory=list)
    # Power Query type conversions the view does not apply (``mquery_handoff``)
    type_changes: list[str] = field(default_factory=list)
    # Power BI calculated columns translated into this table's source view (calc_column_views).
    # They are real columns of the view, so a join may key on them, as on a GROUP BY column.
    calc_view_columns: list[str] = field(default_factory=list)
    # Why the config generator found no source for this table (``mquery_handoff``), e.g. a
    # Table.Combine member step it does not reproduce; reported with every refused measure.
    source_refusal: str = ""
    # The source is not Power BI's rows (``source_approximation.py``): what differs, which every
    # measure on the table carries as its approximation. "" for an exact source.
    source_approximation: str = ""
    # The source is exact for a declared parameter value only (``m_parameter_values``): the
    # stated difference every measure on the table carries. "" otherwise.
    source_stated_difference: str = ""
    # Measures over several facts homed here for the approximation round
    # (``approximation_homes``): Power BI name -> the other facts it reads.
    approximation_homes: dict[str, list[str]] = field(default_factory=dict)


@dataclass
class MetricViewSpec:
    """Complete UC Metric View specification for one fact table."""

    fact_table_key: str
    source_table: str
    view_name: str
    comment: str
    joins: list[dict]
    dimensions: list[dict]
    measures: list[TranslationResult]
    untranslatable: list[TranslationResult]
    base_measure_count: int = 0
    dax_measure_count: int = 0
    switch_measure_count: int = 0
    implicit_measure_count: int = 0
    source_filter: str = ""  # MQuery WHERE → UC MV filter: key
    source_sql: str = ""  # Inline SQL for source: |-
    # The fact's columns when fully known (its native SQL's select list), else empty:
    # a join on a fact column outside this list cannot deploy (join_columns.py).
    fact_columns: list[str] = field(default_factory=list)
    # The same columns keyed by lower-case name, with the spelling the view exposes them under
    # (``{"plantcode": "PlantCode"}``), so a reference is written as the view spells it.
    column_spellings: dict[str, str] = field(default_factory=dict)
    # Metric view parameters (``slicer_parameters``): {name, data_type, default,
    # allowed_values, selector}. Only the ones a written measure reads are emitted.
    parameters: list[dict] = field(default_factory=list)
    # The source is a query that passes a table's columns through, with rank attributes added
    # (static_ranks.py). Which columns the table has is not known, so no column is checked.
    static_rank_source: bool = False
    # Notes on the view's dimension tables (dimension_tables.py: key casts, column caps). Kept
    # here so a rebuilt comment keeps them.
    dimension_notes: list[str] = field(default_factory=list)
    # Columns a source query added to the fact's own (calendar_rows.py, disconnected_totals.py):
    # a measure or join may read them although the fact has no such column.
    derived_source_columns: list[str] = field(default_factory=list)
    # The same source query with the fact, the joins and other tables as placeholders, for read
    # mode to fill in with the source-layer views (source_template.py). Empty: none was added.
    source_template: str = ""
    # One (table key or "join:<alias>", its text outside read mode) per placeholder of the template.
    source_template_tables: list[tuple[str, str]] = field(default_factory=list)


@dataclass
class MStep:
    """A single M transform step from PBI scan data."""

    step_type: str  # "SelectRows" | "ReplaceValue" | "AddColumn" | etc.
    raw_expression: str  # original M code for this step


@dataclass
class ScanTableInfo:
    """Extracted info from a PBI scan table with NativeQuery."""

    pbi_table_name: str
    raw_m_expression: str
    native_sql: str  # SQL extracted from Value.NativeQuery(...)
    m_steps: list  # list[MStep]
    has_union: bool
    pbi_columns: list  # columns from scan (name, dataType, columnType, expression)
    storage_mode: str = ""  # 'Import', 'DirectQuery', 'Dual', etc.
