"""Construction and execution of the metric-view pipeline."""

from __future__ import annotations

import copy
import logging
from collections.abc import Mapping
from typing import TYPE_CHECKING, Optional, TypedDict

from .model_inputs import ParsedModelInputs
from .previous_run_pins import (
    PIN_COMMENT,
    PinPlan,
    pin_outcome,
    stale_pins,
)

if TYPE_CHECKING:
    from src.services.tools.metric_view_utils.pipeline import MetricViewPipeline

logger = logging.getLogger(__name__)


def _build_and_run(
    *,
    measures: list[dict],
    parsed: ParsedModelInputs,
    config: dict,
    inner_dim_joins: bool,
    unflatten_tables: bool,
    llm_config: dict | None,
    source_columns: dict[str, list[str]] | None = None,
    source_column_types: dict[str, dict[str, str]] | None = None,
) -> MetricViewPipeline:
    from src.services.tools.metric_view_utils.pipeline import MetricViewPipeline

    scan_parser = parsed.scan_parser
    pipeline = MetricViewPipeline(
        mapping=measures,
        mquery_tables=parsed.mquery_tables,
        config=config,
        inner_dim_joins=inner_dim_joins,
        scan_data=parsed.scan_data,
        unflatten_tables=unflatten_tables or bool(parsed.scan_data),
        relationships_enrichment=parsed.relationships_enrichment,
        llm_config=llm_config,
        inactive_relationships=parsed.inactive_relationships or None,
        m2n_relationships=parsed.m2n_relationships or None,
        refresh_policy_tables=scan_parser.get_refresh_policy_tables() or None,
        no_summarize_columns=scan_parser.get_no_summarize_columns() or None,
        rls_tables=scan_parser.get_rls_tables() or None,
        relationships=parsed.relationships or None,
        source_columns=source_columns,
        source_column_types=source_column_types,
    )
    pipeline.run()
    return pipeline


def _without_pins(config: dict, dropped: set) -> dict:
    """``config`` with the rerun-pin entries of ``dropped`` (table, measure) removed."""
    overrides = config.get("manual_overrides")
    if not isinstance(overrides, dict):
        return config
    kept = {
        table: [
            entry
            for entry in (entries or [])
            if not (
                isinstance(entry, dict)
                and entry.get("comment") == PIN_COMMENT
                and (table, str(entry.get("name"))) in dropped
            )
        ]
        for table, entries in overrides.items()
    }
    return {**config, "manual_overrides": kept}


class SourceColumnInputs(TypedDict):
    """``run_pipeline``'s source-column keyword arguments."""

    source_columns_json: object
    declare_source_columns: bool


def source_column_inputs(
    source_columns_json: object, kwargs: Mapping[str, object]
) -> SourceColumnInputs:
    """``run_pipeline``'s source-column arguments for one generator call.

    The reconciliation loop reads the deployed views' columns itself and passes them in; its
    own generations (``_in_recon_loop``) never declare columns from the DDL, so the loop runs
    as before. Any other call in read mode takes them from the DDL it emits
    (``declared_layer_columns``) when none are given."""
    return {
        "source_columns_json": source_columns_json,
        "declare_source_columns": not kwargs.get("_in_recon_loop"),
    }


def declared_layer_columns(
    parsed: ParsedModelInputs, config: dict
) -> dict[str, list[str]]:
    """``{table: columns}`` of the source-layer views as their DDL declares them, in read mode
    with ``use_source_columns`` on; ``{}`` otherwise.

    Without the reconciliation loop nothing is deployed, so no view's columns can be read. The
    generator writes the layer's DDL itself, so it builds that DDL once up front (it does not
    depend on the measures) and reads the columns off it (``source_view_columns``). They are
    then used as the loop uses the columns it reads: a metric view names a column the way its
    view spells it, and a reference to one the view does not have is dropped with the reason.
    A view whose columns the DDL does not show (``SELECT *`` of a table) is listed with ``[]``:
    it exists, and nothing is checked against it."""
    from src.services.tools.metric_view_utils.scan_data_parser import raw_m_by_table
    from src.services.tools.metric_view_utils.source_artifacts import (
        build_source_layer,
    )
    from src.services.tools.metric_view_utils.source_columns import (
        source_columns_enabled,
    )
    from src.services.tools.metric_view_utils.source_layer_binding import (
        read_from_source_layer,
    )
    from src.services.tools.metric_view_utils.source_view_columns import (
        declared_source_columns,
        physical_columns,
    )

    if not (read_from_source_layer(config) and source_columns_enabled(config)):
        return {}
    # Fail-open by itself: a view it cannot build is left out (and then not checked).
    ddl = build_source_layer(
        {},
        parsed.mquery_tables,
        config,
        "catalog",
        "schema",
        mquery_expressions=raw_m_by_table(None, parsed.scan_data, config),
    )
    declared = declared_source_columns(ddl, physical_columns(config))
    logger.info(
        "[UCMV] read mode without the loop: columns of %d of %d source view(s) read "
        "off their DDL",
        sum(1 for cols in declared.values() if cols),
        len(declared),
    )
    return declared


def run_pipeline(
    *,
    measures: list[dict],
    parsed: ParsedModelInputs,
    config: dict,
    inner_dim_joins: bool,
    unflatten_tables: bool,
    llm_config: dict | None,
    pins: Optional[PinPlan] = None,
    source_columns_json: object = None,
    declare_source_columns: bool = False,
) -> MetricViewPipeline:
    """Build the pipeline from the parsed inputs and run it.

    ``source_columns_json``: the source views' columns (``source_columns.parse_source_columns``),
    with their types when given. ``declare_source_columns``: when none are given, take them from
    the source-layer DDL (``declared_layer_columns``).

    With ``pins`` (rerun pins from a previous run): a pin that no longer fits the view it
    landed in is dropped, and the pipeline runs once more without it. The returned pipeline
    carries ``pin_outcome``. If the inputs cannot be copied for that second run, the pins are
    not used at all (a plain run is always correct).
    """

    from src.services.tools.metric_view_utils.source_columns import (
        parse_source_column_types,
        parse_source_columns,
    )

    source_columns = parse_source_columns(source_columns_json)
    source_column_types = parse_source_column_types(source_columns_json)
    if not source_columns and declare_source_columns:
        source_columns = declared_layer_columns(parsed, config)

    def build(m: list[dict], p: ParsedModelInputs, c: dict) -> MetricViewPipeline:
        return _build_and_run(
            measures=m,
            parsed=p,
            config=c,
            inner_dim_joins=inner_dim_joins,
            unflatten_tables=unflatten_tables,
            llm_config=llm_config,
            source_columns=source_columns,
            source_column_types=source_column_types,
        )

    if pins is None or not pins.pins:
        return build(measures, parsed, config)
    try:
        pristine = copy.deepcopy((measures, parsed, config))
    except (copy.Error, TypeError, RecursionError) as e:  # pins are optional
        logger.warning("[UCMV] rerun pins skipped (inputs not copyable): %s", e)
        return build(measures, parsed, config)
    pipeline = build(measures, parsed, config)
    stale = stale_pins(pipeline.all_specs, pins)
    if stale:
        logger.info(
            "[UCMV] %d rerun pin(s) no longer fit their view; retranslating them",
            len(stale),
        )
        pristine_measures, pristine_parsed, pristine_config = pristine
        pipeline = build(
            pristine_measures,
            pristine_parsed,
            _without_pins(pristine_config, set(stale)),
        )
        pins = pins.without(stale)
    # Read back by previous_run_pins.pin_report (not declared on the pipeline class).
    setattr(pipeline, "pin_outcome", pin_outcome(pipeline.all_specs, pins, stale))
    return pipeline
