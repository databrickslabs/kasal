"""Source-layer views, PBI-only ingestion tasks and the PBI validation hook.

Three extra outputs, each its own key on the tool result: the source-layer views
the metric views sit on (rec#3), the tables that need an ingestion snapshot rather
than a SQL translation (S8), and the validation-loop status (rec#4). They share one
fail-open step so an error here never costs the views themselves.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from src.services.tools.metric_view_utils.source_layer_binding import (
    read_from_source_layer,
)

if TYPE_CHECKING:
    from src.services.tools.metric_view_utils.data_classes import TableInfo
    from src.services.tools.metric_view_utils.pipeline import MetricViewPipeline
    from src.services.tools.metric_view_utils.source_layer_check import (
        SourceColumnCheck,
    )

logger = logging.getLogger(__name__)


@dataclass
class SourceLayerOutputs:
    """The three source-layer style outputs, empty when the step was skipped."""

    source_layer_ddl: dict = field(default_factory=dict)
    pbi_only_ingestion_tasks: list = field(default_factory=list)
    pbi_validation: dict = field(default_factory=dict)
    # True when the metric views read the layer. The DDL is emitted in every run (the
    # reconciliation loop's probe uses it), but the deployer creates it only in read mode.
    read_mode: bool = False
    # Read mode: every metric-view reference checked against the columns the layer's DDL
    # declares (``source_layer_check``); {} otherwise.
    source_column_check: Mapping[str, object] = field(default_factory=dict)

    def answer(self) -> dict:
        """The generator's answer keys this step builds."""
        return {
            "source_layer_ddl": self.source_layer_ddl,
            "source_layer_read_mode": self.read_mode,
            "source_column_check": self.source_column_check,
            "pbi_only_ingestion_tasks": self.pbi_only_ingestion_tasks,
            "pbi_validation": self.pbi_validation,
        }


def checked_references(
    yaml_output: dict, ddl: dict, config: Mapping[str, object] | None = None
) -> SourceColumnCheck:
    """``check_source_layer_references`` of the emitted views, logged per view with a problem.
    ``config``: its ``source_table_columns`` resolve a ``*`` over a listed table."""
    from src.services.tools.metric_view_utils.source_layer_check import (
        check_source_layer_references,
    )
    from src.services.tools.metric_view_utils.source_view_columns import (
        physical_columns,
    )

    report = check_source_layer_references(
        yaml_output or {}, ddl or {}, physical_columns(config)
    )
    for view, problems in report["problems"].items():
        logger.warning(
            "[UCMVGenerator] %s reads %d column(s) its source views do not have "
            "(it fails on deploy): %s",
            view,
            len(problems),
            "; ".join(problems[:3]),
        )
    for problem in report["source_layer"]:
        logger.warning("[UCMVGenerator] %s", problem)
    return report


def build_source_layer_outputs(
    *,
    pipeline: MetricViewPipeline,
    mquery_tables: dict[str, TableInfo],
    config: dict,
    catalog: str,
    schema: str,
    yaml_output: dict,
    validate_against_pbi: bool,
    access_token: str | None,
    workspace_id: str | None,
    dataset_id: str | None,
    pbi_api_base_url: str | None,
) -> SourceLayerOutputs:
    """Build the source-layer DDL, ingestion tasks and validation report (fail-open)."""
    outputs = SourceLayerOutputs(read_mode=read_from_source_layer(config))
    try:
        from src.services.tools.metric_view_utils.source_artifacts import (
            build_source_layer,
            detect_pbi_only_tables,
            run_pbi_validation,
        )

        mq_exprs = getattr(pipeline, "_mquery_expressions", {}) or {}
        # The pipeline builds the views while emitting YAML (so read mode binds to
        # the very same views); reuse them rather than planning them twice.
        built_views = getattr(pipeline, "source_layer_views", None)
        outputs.source_layer_ddl = (
            built_views
            if built_views is not None
            else build_source_layer(
                pipeline.all_specs,
                mquery_tables,
                config,
                catalog,
                schema,
                mquery_expressions=mq_exprs,
            )
        )
        if outputs.read_mode:
            outputs.source_column_check = checked_references(
                yaml_output, outputs.source_layer_ddl, config
            )
        outputs.pbi_only_ingestion_tasks = detect_pbi_only_tables(
            mq_exprs, catalog, schema
        )
        # rec#4: only build a live PBI callback when explicitly opted in (and
        # creds are present) — otherwise run_pbi_validation reports "skipped"
        # and makes no network calls.
        evaluate_fn = None
        # The request carries the run's Power BI token, so the target must pass
        # the same allowlist (https + Power BI host, UUID ids) as extraction.
        from src.services.tools.uc_metric_view_generator_utils.pbi_api_extraction import (
            validate_pbi_inputs,
        )

        pbi_ok, pbi_reason = (
            validate_pbi_inputs(
                str(workspace_id or ""),
                str(dataset_id or ""),
                str(pbi_api_base_url or ""),
            )
            if validate_against_pbi
            else (False, "")
        )
        if validate_against_pbi and not pbi_ok:
            logger.warning("[UCMVGenerator] PBI validation skipped: %s", pbi_reason)
        if pbi_ok:
            from src.services.tools.metric_view_utils.source_artifacts import (
                build_pbi_evaluate_fn,
            )

            evaluate_fn = build_pbi_evaluate_fn(
                access_token,
                workspace_id,
                dataset_id,
                base_url=pbi_api_base_url,
            )
        outputs.pbi_validation = run_pbi_validation(
            pipeline.all_specs, yaml_output, evaluate_fn=evaluate_fn
        )
        if outputs.source_layer_ddl or outputs.pbi_only_ingestion_tasks:
            logger.info(
                "[UCMVGenerator] source layer: %s view(s); PBI-only ingestion tasks: %s",
                len(outputs.source_layer_ddl),
                len(outputs.pbi_only_ingestion_tasks),
            )
    except Exception as e:
        logger.warning(
            "[UCMVGenerator] source-layer/ingestion/validation step skipped: %s",
            e,
            exc_info=True,
        )
    return outputs
