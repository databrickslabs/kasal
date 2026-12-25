"""Emitting a finished ``MetricViewPipeline`` run: the YAML and deploy SQL of every view.

Kept beside ``pipeline.py``. Before a view is written its sources are completed
(``{catalog}``/``{schema}`` tokens, a 2-part source's catalog), the source-layer views are
built and, in read mode, the specs are rebound onto them; joins to a table with no Unity
Catalog source are removed with what reads them, and a bound view's missing columns are
guarded (``source_column_guard``).
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping

from . import multi_fact_views
from .config_target import with_target_line
from .data_classes import MetricViewSpec
from .pipeline_port import PipelinePort
from .replacing_filters import ReplacingFilter
from .source_artifacts import build_source_layer
from .source_column_guard import guard_bound_spec, view_key_by_name
from .source_column_pass import absent_todo_columns, guard_combined_views
from .source_columns import rename_references
from .source_layer_binding import (
    SourceLayerBinding,
    bind_metric_views,
    calc_columns_by_key,
    normalized_name,
    raw_source_by_key,
    read_from_source_layer,
    source_layer_naming,
)
from .source_view_columns import physical_columns
from .sql_emitter import emit_deploy_sql
from .unresolvable_joins import (
    drop_unresolvable_joins,
    file_sourced_tables,
    sourceless_leaves,
)
from .yaml_emitter import emit_yaml

# ── Completing the sources ────────────────────────────────────────────


def resolve_placeholders_in_spec(
    spec: MetricViewSpec, catalog: str, schema: str
) -> None:
    """Substitute any surviving {catalog}/{schema} tokens in a spec's join
    sources + source table. Idempotent, mutates in place. Belt-and-suspenders
    net at the single emit choke point where catalog/schema are known —
    covers API/self-extract mode and externally-supplied configs, not just the
    config-gen path (which also resolves them at build_config time)."""

    def _sub(val: str) -> str:
        if "{catalog}" in val or "{schema}" in val:
            return val.replace("{catalog}", catalog).replace("{schema}", schema)
        return val

    # A value that is not a string is left as it is.
    source_table = getattr(spec, "source_table", None)
    if source_table and isinstance(source_table, str):
        spec.source_table = _sub(source_table)
    for j in getattr(spec, "joins", None) or []:
        if "source" in j and isinstance(j["source"], str):
            j["source"] = _sub(j["source"])


def infer_source_catalog(all_specs: Mapping[str, MetricViewSpec]) -> str | None:
    """The model's dominant SOURCE catalog, inferred from specs whose source
    is already a 3-level ``catalog.schema.table``.

    Used to qualify a source resolved from a ``Value.NativeQuery`` native-SQL
    ``FROM`` clause, which uses an implicit-catalog ``schema.table`` (e.g.
    ``acme_datamart_mtc.fm016_...``) and would otherwise emit a 2-part source
    that cannot be deployed. Placeholder ``main.default.*`` / ``TODO.*``
    sources are not real source catalogs and are ignored. Returns ``None``
    when there is no evidence — we never guess a catalog out of thin air."""
    cats: Counter = Counter()
    for s in all_specs.values():
        st = getattr(s, "source_table", "") or ""
        low = st.lower()
        if st.count(".") == 2 and not (
            low.startswith("todo") or low.startswith("main.default.")
        ):
            cats[st.split(".", 1)[0]] += 1
    return cats.most_common(1)[0][0] if cats else None


def _qualified(st: str, default_src_catalog: str) -> str:
    """``st`` with the catalog prepended when it is a 2-part ``schema.table``."""
    if not st or "(" in st or " " in st.strip():
        return st
    low = st.lower()
    if st.count(".") == 1 and not (low.startswith("todo") or st.startswith("{")):
        return f"{default_src_catalog}.{st}"
    return st


def _qualify_join_sources(joins: object, default_src_catalog: str) -> None:
    """Join sources too: a 2-part ``schema.table`` (from native SQL with an implicit
    catalog) is resolved against the METRIC VIEW's catalog at deploy, which is the
    target, not the source."""
    for j in joins if isinstance(joins, list) else []:
        if isinstance(j, dict):
            if isinstance(j.get("source"), str):
                j["source"] = _qualified(j["source"], default_src_catalog)
            _qualify_join_sources(j.get("joins"), default_src_catalog)


def qualify_source_catalog(
    spec: MetricViewSpec, default_src_catalog: str | None
) -> None:
    """Prepend the inferred source catalog to a 2-part (``schema.table``)
    source so it becomes a 3-level ``catalog.schema.table``. Idempotent;
    a no-op without an inferred catalog, or on sources that are already
    3-level, bare, placeholders, or unresolved ``{token}`` templates."""
    if not default_src_catalog:
        return
    source_table = getattr(spec, "source_table", None)
    if isinstance(source_table, str):
        spec.source_table = _qualified(source_table, default_src_catalog)
    _qualify_join_sources(getattr(spec, "joins", None), default_src_catalog)


def _complete_sources(pipeline: PipelinePort, catalog: str, schema: str) -> None:
    """Every spec's sources with the target's tokens and the inferred source catalog."""
    default_src_catalog = pipeline._infer_source_catalog()
    for spec in pipeline.all_specs.values():
        pipeline._resolve_placeholders_in_spec(spec, catalog, schema)
        pipeline._qualify_source_catalog(spec, default_src_catalog)


# ── Source layer, unresolvable joins and the column guard ─────────────


def untranslated_calc_columns(
    pipeline: PipelinePort,
) -> dict[str, frozenset[str]]:
    """The calculated columns that stay a TODO: a reference to one of the others is untranslated.
    A translated one is a real column of its view and is not flagged."""
    translated = pipeline._translated_calc_names()
    return {
        key: names - frozenset(translated.get(key, ()))
        for key, names in calc_columns_by_key(pipeline.config).items()
    }


def _bind_source_layer(
    pipeline: PipelinePort, catalog: str, schema: str
) -> dict[str, MetricViewSpec]:
    """Build the source-layer views and, in read mode, the specs rebound onto
    them. Returns the rebound specs (empty when read mode is off or disabled)."""
    pipeline.source_layer_views = build_source_layer(
        pipeline.all_specs,
        pipeline.mquery_tables,
        pipeline.config,
        catalog,
        schema,
        mquery_expressions=pipeline._mquery_expressions,
        combined_sources=pipeline.combined_sources,
        column_renames=pipeline.column_renames,
        source_columns=pipeline.source_columns,
    )
    if not read_from_source_layer(pipeline.config):
        return {}
    try:
        naming = source_layer_naming(pipeline.config)
    except ValueError as exc:
        pipeline.source_layer_binding = SourceLayerBinding.disabled(str(exc))
        pipeline._limitations["source_layer_binding"] = (
            pipeline.source_layer_binding.to_dict()
        )
        return {}
    bound, pipeline.source_layer_binding = bind_metric_views(
        pipeline.all_specs,
        pipeline.source_layer_views,
        catalog=catalog,
        schema=schema,
        naming=naming,
        raw_by_key=raw_source_by_key(pipeline.all_specs, pipeline.mquery_tables),
        calc_columns=pipeline._untranslated_calc_columns(),
        join_key_map=pipeline.config.get("join_key_map"),
        physical=physical_columns(pipeline.config),
    )
    pipeline._limitations["source_layer_binding"] = (
        pipeline.source_layer_binding.to_dict()
    )
    if pipeline.source_columns:
        bound = pipeline._guard_source_columns(
            bound, pipeline.source_layer_binding.views
        )
    return bound


def _remove_unresolvable_joins(
    pipeline: PipelinePort,
    bound: dict[str, MetricViewSpec],
    catalog: str,
    schema: str,
) -> dict[str, MetricViewSpec]:
    """Remove the joins to a table with no Unity Catalog source (``unresolvable_joins``),
    with what reads them. In read mode the bound specs are replaced and the removed
    measures move to the table's untranslated list; otherwise the specs change in place.
    """
    jkm = pipeline.config.get("join_key_map") or {}
    binding = pipeline.source_layer_binding
    result = drop_unresolvable_joins(
        bound or pipeline.all_specs,
        namespace=f"{catalog}.{schema}",
        placeholders=sourceless_leaves(pipeline.mquery_tables, jkm),
        known_tables=pipeline.unflatten_policy.known_tables,
        views=binding.views.values() if binding is not None else (),
        dimension_of={
            str(v.get("alias")): str(k)
            for k, v in jkm.items()
            if isinstance(v, dict) and v.get("alias")
        },
        file_sourced=file_sourced_tables(pipeline._mquery_expressions),
    )
    seen = {(g["fact"], g["join"]) for g in pipeline._unresolvable_join_gaps}
    pipeline._unresolvable_join_gaps += [
        g for g in result.gaps if (g["fact"], g["join"]) not in seen
    ]
    if bound:
        for key, removed in result.removed.items():
            _record_removed_measures(pipeline.all_specs, key, removed)
        return result.specs
    for key in result.removed:
        spec, new = pipeline.all_specs[key], result.specs[key]
        spec.joins, spec.dimensions = new.joins, new.dimensions
        spec.measures, spec.untranslatable = new.measures, new.untranslatable
    return bound


def guard_source_columns(
    pipeline: PipelinePort,
    bound: dict[str, MetricViewSpec],
    views: dict[str, str],
) -> dict[str, MetricViewSpec]:
    """Drop what reads a column a bound view does not have, where the views' columns are
    known (``source_column_guard``). Removed measures are also moved to the table's
    untranslated list, so the results report them."""
    exposed = pipeline._exposed_columns()
    columns = {
        key: frozenset(c.lower() for c in cols)
        for key, cols in exposed.items()
        if key in views and cols  # an empty list: the view's columns are unknown
    }
    key_by_view = view_key_by_name(views)
    absent = absent_todo_columns(
        pipeline, views, columns
    )  # SELECT * views' TODO columns
    guarded: dict[str, MetricViewSpec] = {}
    gaps: list[dict[str, str]] = []
    for key, spec in bound.items():
        _rename_join_references(spec, key_by_view, pipeline.column_renames)
        guarded[key], result = guard_bound_spec(
            key,
            spec,
            columns_by_key=columns,
            key_by_view=key_by_view,
            absent_by_key=absent,
        )
        gaps += [gap.to_dict() for gap in result.gaps]
        _record_removed_measures(pipeline.all_specs, key, result.removed_measures)
    if gaps:
        recorded = pipeline._limitations.get("source_column_gaps")
        if not isinstance(recorded, list):
            recorded = pipeline._limitations["source_column_gaps"] = []
        recorded.extend(gaps)
    return guarded


def _rename_in_spec(spec: MetricViewSpec, alias: str, renames: dict[str, str]) -> None:
    """Every ``<alias>.<col>`` of the spec's dimensions, measures and joins renamed."""
    for dim in spec.dimensions:
        dim["expr"] = rename_references(str(dim.get("expr") or ""), alias, renames)
    for measure in spec.measures:
        if measure.sql_expr:
            measure.sql_expr = rename_references(measure.sql_expr, alias, renames)
    for other in spec.joins:
        for field_name in ("join_on", "on"):
            if other.get(field_name):
                other[field_name] = rename_references(
                    str(other[field_name]), alias, renames
                )


def _rename_join_references(
    spec: MetricViewSpec,
    key_by_view: dict[str, str],
    column_renames: Mapping[str, dict[str, str]],
) -> None:
    """A joined view's renamed column is referenced under the new name (``<join>.<col>``)."""
    for join in spec.joins:
        target = key_by_view.get(normalized_name(str(join.get("source") or "")))
        renames = column_renames.get(target) if target else None
        alias = str(join.get("name") or "")
        if not renames or not alias:
            continue
        _rename_in_spec(spec, alias, renames)


def _record_removed_measures(
    all_specs: Mapping[str, MetricViewSpec], key: str, removed: list
) -> None:
    """Take measures the guard removed out of the table's measures, into its untranslated list."""
    original = all_specs.get(key)
    if original is None or not removed:
        return
    gone = {id(m) for m in removed}
    original.measures = [m for m in original.measures if id(m) not in gone]
    original.untranslatable = [*original.untranslatable, *removed]


# ── Emitting ──────────────────────────────────────────────────────────


def _view_yaml(
    pipeline: PipelinePort,
    table_key: str,
    spec: MetricViewSpec,
    emitted: MetricViewSpec,
) -> str:
    """The YAML of one view (``emitted``: the spec as bound for writing). The measures it
    caveats for a replacing CALCULATE filter are added to ``pipeline.replacing_rows``.
    """
    dim_meta = pipeline._dimension_metadata.get(table_key, {})
    meas_meta = pipeline._measure_metadata.get(table_key, {})
    dim_order = pipeline.metadata_gen.get_dimension_order(table_key)
    findings: list[tuple[str, ReplacingFilter]] = []
    text = emit_yaml(
        emitted,
        findings=findings,
        measure_metadata=meas_meta,
        dimension_metadata=dim_meta,
        dimension_order=dim_order,
        column_alias_map=getattr(pipeline, "_column_alias_map", {}),
        known_missing_tables=getattr(pipeline, "_known_missing_tables", set()),
        fact_join_map=getattr(pipeline, "_fact_join_map", {}),
        percentage_multiplier_patterns=pipeline.config.get(
            "percentage_multiplier_patterns"
        ),
        budget_suffix=pipeline.config.get("budget_suffix"),
        pbi_format_strings=pipeline.config.get("measure_format_strings"),
    )
    pipeline.replacing_rows.extend(
        (spec.view_name, name, found) for name, found in findings
    )
    return text


def emit_all_yaml(pipeline: PipelinePort, catalog: str, schema: str) -> dict[str, str]:
    """The YAML of every view, by table key (see ``MetricViewPipeline.emit_all_yaml``)."""
    result = {}
    _complete_sources(pipeline, catalog, schema)
    with multi_fact_views.set_aside(pipeline) as combined:
        emit_specs = _bind_source_layer(pipeline, catalog, schema)
        emit_specs = _remove_unresolvable_joins(pipeline, emit_specs, catalog, schema)
    emit_specs = multi_fact_views.reassemble(pipeline, combined, emit_specs)
    emit_specs = guard_combined_views(pipeline, emit_specs, combined)
    pipeline.replacing_rows = []
    for table_key, spec in pipeline.all_specs.items():
        emitted = emit_specs.get(table_key, spec)
        emitted.comment = with_target_line(emitted.comment, catalog, schema)
        result[table_key] = _view_yaml(pipeline, table_key, spec, emitted)
    pipeline.emitted_yaml = dict(result)
    return result


def emit_all_sql(pipeline: PipelinePort, catalog: str, schema: str) -> dict[str, str]:
    """The deploy SQL of every view, by table key."""
    result = {}
    _complete_sources(pipeline, catalog, schema)
    if not read_from_source_layer(pipeline.config):
        _remove_unresolvable_joins(pipeline, {}, catalog, schema)
    for table_key, spec in pipeline.all_specs.items():
        result[table_key] = emit_deploy_sql(spec, catalog=catalog, schema=schema)
    return result
