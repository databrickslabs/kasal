"""The tracer pipeline a crew or flow subprocess builds for its run.

Both subprocess paths build the same pipeline: a TracerProvider for the run, the
batched DB exporter (the execution_trace rows the UI reads) and the SSE
processor (live trace updates). The provider becomes the global one, so the
event bridge and any instrumentor write through it. When MLflow tracing is
ready, :func:`attach_mlflow_exporter` adds the MLflow exporter; the crew path
calls it while building the pipeline, the flow path once MLflow is configured.

Nothing here can fail a run. Every constructor below only stores its arguments,
so a failure while building the pipeline is a bug, and it is raised. The one
optional piece, the OpenInference CrewAI instrumentor, is skipped when it is not
installed.
"""

import logging
from typing import Optional

from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, SimpleSpanProcessor

from src.services.mlflow.mlflow_setup import MlflowSetupResult
from src.services.otel_tracing.db_exporter import KasalDBSpanExporter
from src.services.otel_tracing.mlflow_exporter import KasalMLflowSpanExporter
from src.services.otel_tracing.otel_config import create_kasal_tracer_provider
from src.services.otel_tracing.sse_processor import KasalSSESpanProcessor
from src.utils.user_context import GroupContext

#: How long the DB exporter batches spans before one write (PERF-014). Spans
#: are exported on the processor's own thread, one transaction per batch rather
#: than per span; one second keeps the UI's trace polling near-live.
DB_EXPORT_DELAY_MS = 1000


def install_run_tracer_provider(
    execution_id: str,
    group_context: Optional[GroupContext],
    logger: logging.Logger,
    label: str,
    *,
    service_name: str = "kasal-crew-engine",
    mlflow_result: Optional[MlflowSetupResult] = None,
) -> TracerProvider:
    """Build the run's provider, make it the global one, and return it.

    ``label`` prefixes the log lines with the path's tag ("[SUBPROCESS]",
    "[FLOW_SUBPROCESS]"), so each path's log reads as it did before.
    """
    provider = create_kasal_tracer_provider(
        job_id=execution_id, service_name=service_name
    )
    provider.add_span_processor(
        BatchSpanProcessor(
            KasalDBSpanExporter(execution_id, group_context),
            schedule_delay_millis=DB_EXPORT_DELAY_MS,
        )
    )
    provider.add_span_processor(KasalSSESpanProcessor(execution_id))
    processors = 2
    if attach_mlflow_exporter(
        provider, execution_id, group_context, mlflow_result, logger, label
    ):
        processors += 1
    trace.set_tracer_provider(provider)
    _instrument_crewai(provider, execution_id, logger, label)
    logger.info(
        "%s OTel pipeline: provider has %d span processor(s) for %s",
        label,
        processors,
        execution_id,
    )
    return provider


def attach_mlflow_exporter(
    provider: TracerProvider,
    execution_id: str,
    group_context: Optional[GroupContext],
    mlflow_result: Optional[MlflowSetupResult],
    logger: logging.Logger,
    label: str,
) -> bool:
    """Add the MLflow span exporter when MLflow tracing is ready. True when added.

    Not in UC trace-storage mode: the exporter writes through MlflowClient to
    the managed artifact store, which cannot populate the ``<prefix>_otel_*``
    Delta tables. There, native autolog and the inline ``start_root_trace``
    wrapper produce the spans through MLflow's own tracer, and leaving
    ``otel_exporter_active`` False keeps that wrapper on.
    """
    if mlflow_result is None:
        return False
    if mlflow_result.uc_trace_storage:
        logger.info(
            "%s UC trace storage active — native MLflow autolog writes the UC "
            "trace; imperative KasalMLflowSpanExporter not added",
            label,
        )
        return False
    if not mlflow_result.tracing_ready:
        return False
    provider.add_span_processor(
        SimpleSpanProcessor(
            KasalMLflowSpanExporter(execution_id, mlflow_result, group_context)
        )
    )
    mlflow_result.otel_exporter_active = True
    logger.info(
        "%s MLflow span exporter added to OTel pipeline for %s", label, execution_id
    )
    return True


def _instrument_crewai(
    provider: TracerProvider, execution_id: str, logger: logging.Logger, label: str
) -> None:
    """Instrument CrewAI with OpenInference, when that optional package is there."""
    try:
        from openinference.instrumentation.crewai import CrewAIInstrumentor
    except ImportError:
        logger.info(
            "%s OTel tracing enabled (no CrewAI instrumentor) for %s",
            label,
            execution_id,
        )
        return
    CrewAIInstrumentor().instrument(tracer_provider=provider)
    logger.info(
        "%s OTel tracing enabled with CrewAI instrumentation for %s",
        label,
        execution_id,
    )
