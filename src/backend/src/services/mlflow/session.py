"""Conversation and run identity shared by native and event-exported MLflow traces."""

import logging
from typing import Any, Mapping, Optional

logger = logging.getLogger(__name__)


def session_id_from(
    config: Mapping[str, Any], inputs: Optional[Mapping[str, Any]] = None
) -> Optional[str]:
    value = config.get("session_id") or (inputs or {}).get("session_id")
    value = value or (config.get("inputs") or {}).get("session_id")
    return value if isinstance(value, str) and value.strip() else None


def tag_session(
    span: Any, session_id: Optional[str], user: Optional[str] = None
) -> None:
    """Update trace metadata while the trace is live, before either exporter flushes.

    The client API used by the event exporter does not activate its root span.
    Bind it temporarily; the context manager restores the caller's active trace.
    """
    if span is None or not session_id:
        return
    try:
        import mlflow
        from mlflow.tracing.provider import safe_set_span_in_context

        metadata = {"mlflow.trace.session": str(session_id)}
        if user:
            metadata["mlflow.trace.user"] = str(user)
        with safe_set_span_in_context(span):
            mlflow.update_current_trace(metadata=metadata)
    except Exception:
        logger.warning(
            "Could not associate the MLflow trace with its session", exc_info=True
        )


def trace_run_name(
    config: Mapping[str, object],
    inputs: Optional[Mapping[str, object]] = None,
    execution_id: Optional[str] = None,
) -> str:
    """Resolve a human-meaningful run name for the MLflow root span.

    Mirrors the ``execution_name`` precedence in crew_preparation.py so the
    trace root span matches the run name shown elsewhere, and falls back to the
    execution id so the span is never an opaque ``"Unnamed"`` when any
    identifier is available. ``run_name`` is frequently nested under
    ``inputs`` rather than at the top level, which is why the previous
    ``config.get("run_name")`` alone produced ``crew_kickoff:Unnamed``.
    """
    nested = config.get("inputs")
    config_inputs = nested if isinstance(nested, dict) else {}
    arg_inputs = inputs if isinstance(inputs, dict) else {}
    for candidate in (
        config.get("run_name"),
        arg_inputs.get("run_name"),
        config_inputs.get("run_name"),
        config.get("crew_name"),
        config.get("name"),
        config.get("execution_id"),
        execution_id,
    ):
        if candidate and str(candidate).strip():
            return str(candidate).strip()
    return "Unnamed"
