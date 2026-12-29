"""Steps 7–9 of subprocess MLflow setup: tracing on, autologs, synchronous logging.

Called by ``configure_mlflow_in_subprocess`` once the experiment is bound. Each
step only does the work; whether its failure disables tracing for the run is
decided there.
"""

from __future__ import annotations

import logging
from typing import Optional

from src.services.mlflow.trace_target import BoundExperiment
from src.utils.databricks_app import service_principal_env


def log_tracing_enabled(alog: logging.Logger) -> None:
    """Step 7: log that tracing is on, with MLflow's own view when it has one."""
    import mlflow

    is_enabled_fn = getattr(getattr(mlflow, "tracing", None), "is_enabled", None)
    if callable(is_enabled_fn):
        alog.info(
            "[SUBPROCESS] MLflow tracing enabled (is_enabled=%s)", is_enabled_fn()
        )
    else:
        alog.info("[SUBPROCESS] MLflow tracing enabled")


def enable_run_autologs(uc_trace_active: bool, alog: logging.Logger) -> None:
    """Step 8: autologs via mlflow_integration.py.

    Native MLflow autolog (crewai + litellm) is what produces the spans
    that flow through MLflow's own tracer. With UC trace storage active
    those spans are written to the `<prefix>_otel_*` Delta tables by
    DatabricksUCTableSpanExporter (log_spans -> warehouse, no localhost
    sidecar). The inline start_root_trace wrapper (execute_with_mlflow_trace,
    gated on otel_exporter_active=False) adds the named root span; autolog
    nests the agent/LLM child spans under it. In both UC and legacy modes
    we enable the same autologs — the difference is only the destination
    (UC tables vs managed experiment).
    """
    from src.services.mlflow.integration import enable_autologs as _enable_autologs

    _enable_autologs(
        global_autolog=True,
        global_log_traces=True,
        crewai_autolog=True,
        litellm_spans_only=True,
    )
    if uc_trace_active:
        alog.info(
            "[SUBPROCESS] Native MLflow autolog enabled — spans route to UC "
            "Delta tables via DatabricksUCTableSpanExporter"
        )
    else:
        alog.info("[SUBPROCESS] Autologs configured via tracing service")


def disable_async_logging(alog: logging.Logger) -> None:
    """Step 9: metrics/params logging synchronous (not trace delivery)."""
    import mlflow

    mlflow.config.enable_async_logging(False)
    alog.info(
        "[SUBPROCESS] MLflow metrics async logging disabled; trace queues "
        "are flushed before subprocess exit"
    )


def log_mlflow_state_summary(
    experiment: Optional[BoundExperiment], alog: logging.Logger
) -> None:
    """Step 9: log the tracking URI, host and experiment the run ended up with."""
    import mlflow

    host = service_principal_env()[2]
    alog.info("[SUBPROCESS] MLflow tracking URI: %s", mlflow.get_tracking_uri())
    alog.info("[SUBPROCESS] DATABRICKS_HOST: %s", host or "<unset>")
    if experiment is not None:
        alog.info("[SUBPROCESS] MLflow experiment ID: %s", experiment.experiment_id)
