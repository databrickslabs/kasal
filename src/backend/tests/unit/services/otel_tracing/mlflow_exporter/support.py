"""Span and exporter builders for the MLflow span exporter tests."""

from unittest.mock import MagicMock

from opentelemetry.sdk.trace import ReadableSpan

from src.services.otel_tracing.mlflow_exporter import KasalMLflowSpanExporter


def make_span(
    name="test-span",
    event_type="crew_started",
    agent_name="",
    task_name="",
    tool_name="",
    output_content="",
    start_time=1000,
    end_time=2000,
    status_code_name="OK",
    extra_attrs=None,
):
    span = MagicMock(spec=ReadableSpan)
    span.name = name
    span.start_time = start_time
    span.end_time = end_time

    attrs = {"kasal.event_type": event_type}
    if agent_name:
        attrs["kasal.agent_name"] = agent_name
    if task_name:
        attrs["kasal.task_name"] = task_name
    if tool_name:
        attrs["kasal.tool_name"] = tool_name
    if output_content:
        attrs["kasal.output_content"] = output_content
    if extra_attrs:
        attrs.update(extra_attrs)

    span.attributes = attrs

    status = MagicMock()
    status.status_code = MagicMock()
    status.status_code.name = status_code_name
    span.status = status

    return span


def make_exporter(job_id="job-1"):
    mlflow_result = MagicMock()
    mlflow_result.experiment_id = "exp-123"
    mlflow_result.tracing_ready = True
    return KasalMLflowSpanExporter(
        job_id=job_id,
        mlflow_result=mlflow_result,
        group_context=None,
    )
