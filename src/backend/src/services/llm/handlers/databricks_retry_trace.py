"""OpenTelemetry for ``DatabricksRetryLLM``: the ``kasal.llm.retry`` tracer, the
record of one backoff wait, and the summary event a retry sequence leaves.

Tracing is optional: without OpenTelemetry installed these are no-ops. The OTel
API itself never raises (its specification forbids it), so the only failure
handled here is the package being absent.
"""

from dataclasses import dataclass
from typing import TYPE_CHECKING, Optional

if TYPE_CHECKING:
    from opentelemetry.trace import Tracer


@dataclass(frozen=True)
class RetryWait:
    """One backoff wait, as the ``kasal.llm.retry`` span records it.

    ``attempt`` is 0-indexed; ``error_type`` is "rate_limit", "empty_response",
    "retryable_error" or "model_fallback:<reason>"; ``method`` is the method
    that waits ("call", "acall").
    """

    attempt: int
    max_retries: int
    backoff: float
    error_type: str
    error_message: str
    is_rate_limit: bool
    method: str


def get_retry_tracer() -> Optional["Tracer"]:
    """Lazily obtain an OTel tracer for LLM retry instrumentation.

    Returns ``None`` when OpenTelemetry is not installed. With no global
    TracerProvider configured (e.g. outside subprocess execution) the tracer is
    a no-op proxy; that is fine – spans simply won't be exported. The caller
    must handle ``None`` gracefully (no-op).
    """
    try:
        from opentelemetry import trace as _otel_trace
    except ImportError:
        return None
    return _otel_trace.get_tracer("kasal.llm.retry")


def record_retry_summary(
    model: str, total_attempts: int, total_backoff: float, method: str
) -> None:
    """Add a span event summarising a retry sequence on the current span.

    This is a lightweight annotation: if an outer span is active (e.g. from the
    CrewAI event bridge) the summary appears as an event on that span. With no
    active span, or without OpenTelemetry, this is a no-op.
    """
    try:
        from opentelemetry import trace as _otel_trace
    except ImportError:
        return
    current = _otel_trace.get_current_span()
    if current and current.is_recording():
        current.add_event(
            "llm_retry_summary",
            attributes={
                "kasal.retry.total_attempts": total_attempts,
                "kasal.retry.total_backoff_seconds": total_backoff,
                "kasal.retry.model": model,
                "kasal.retry.method": method,
            },
        )
