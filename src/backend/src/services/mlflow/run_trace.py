"""What the MLflow root trace around a crew or flow kickoff records.

``mlflow_setup.execute_with_mlflow_trace`` (sync and async) runs a kickoff
inside a named root span when setup left tracing ready, and bare otherwise; the
pieces here decide that, name the trace, and fill the span. Autolog nests the
agent and LLM spans under that root.

MLflow's span setters do not raise for a value they cannot encode: it falls
back to the value's ``repr`` (``mlflow.tracing.utils.dump_span_attribute_value``),
so setting attributes and outputs on a live span needs no catch of its own.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable
from typing import Dict, NamedTuple, Optional

from src.services.mlflow.session import trace_run_name
from src.services.mlflow.setup_result import MlflowSetupResult

logger = logging.getLogger(__name__)


_MISSING = object()


def set_trace_attributes(
    span: object,
    config: dict,
    async_logger: Optional[logging.Logger] = None,
    run_name: Optional[str] = None,
) -> None:
    """Set execution metadata attributes on a root trace span.

    Works for both crew and flow configurations.

    Args:
        span: The MLflow LiveSpan / trace object.
        config: Execution configuration dict with keys like ``run_name``,
            ``version``, ``process``, ``agents``, ``tasks``, ``model_name``.
        async_logger: Logger routed to the subprocess log file.
        run_name: Pre-resolved run name (from ``session.trace_run_name``) so
            ``execution.name`` matches the root span name; falls back to the
            same derivation when not supplied.
    """
    alog = async_logger or logger
    set_attribute = getattr(span, "set_attribute", None)
    if span is None or not callable(set_attribute):
        return
    try:
        set_attribute("execution.name", run_name or trace_run_name(config))
        set_attribute("execution.version", config.get("version", "1.0"))
        set_attribute("execution.process_type", config.get("process", "sequential"))
        set_attribute("execution.agent_count", len(config.get("agents", [])))
        set_attribute("execution.task_count", len(config.get("tasks", [])))
        if config.get("model_name"):
            set_attribute("execution.model", config["model_name"])
    except TypeError as e:
        # An ``agents`` or ``tasks`` value that has no length.
        alog.debug("[SUBPROCESS] Could not set trace attributes: %s", e)


def _task_output(task: object) -> Dict[str, object]:
    """One task's entry in a trace's ``tasks_output``."""
    description = getattr(task, "description", _MISSING)
    name = getattr(task, "name", _MISSING)
    raw = getattr(task, "raw", _MISSING)
    return {
        "description": str(task) if description is _MISSING else description,
        "name": "Unknown" if name is _MISSING else name,
        "output": str(task) if raw is _MISSING else raw,
    }


def extract_trace_outputs(
    result: object,
    async_logger: Optional[logging.Logger] = None,
) -> Dict[str, object]:
    """Extract trace-friendly outputs from a crew or flow result object.

    Each attribute the result has is copied; ``tasks_output`` is kept only when
    it can be iterated (a value that cannot is skipped, and the rest are kept).

    Args:
        result: The object returned by ``crew.kickoff()`` or similar.
        async_logger: Logger routed to the subprocess log file.

    Returns:
        Dictionary suitable for ``span.set_outputs()``.
    """
    alog = async_logger or logger
    outputs: Dict[str, object] = {}
    for key in ("raw", "pydantic", "json_dict", "tasks_output", "token_usage"):
        value = getattr(result, key, _MISSING)
        if value is _MISSING:
            continue
        if key != "tasks_output":
            outputs[key] = value
        elif isinstance(value, Iterable):
            outputs[key] = [_task_output(task) for task in value]
        else:
            alog.debug(
                "[SUBPROCESS] Trace outputs skip tasks_output of type %s",
                type(value).__name__,
            )
    return outputs


class RootTrace(NamedTuple):
    """The root trace a kickoff runs inside."""

    name: str
    inputs: Dict[str, object]
    run_name: str
    session_id: Optional[str]


def wants_root_trace(
    mlflow_result: Optional[MlflowSetupResult],
    config: dict,
    inputs: Optional[dict],
    alog: logging.Logger,
) -> bool:
    """Whether a kickoff runs inside an inline root trace; records the session id.

    No when tracing is not ready, and when the OTel MLflow exporter is active:
    it creates the trace, so an inline wrapper would duplicate it.
    """
    if not mlflow_result or not mlflow_result.tracing_ready:
        return False

    from src.services.mlflow.session import session_id_from

    mlflow_result.session_id = session_id_from(config, inputs)
    if mlflow_result.otel_exporter_active:
        alog.info(
            "[SUBPROCESS] OTel MLflow exporter active, executing without inline trace wrapper"
        )
        return False
    return True


def root_trace(
    config: dict,
    inputs: Optional[dict],
    execution_id: Optional[str],
    trace_label: str,
) -> RootTrace:
    """The name, inputs and session of the root trace around one kickoff."""
    from src.services.mlflow.session import session_id_from

    run_name = trace_run_name(config, inputs, execution_id)
    return RootTrace(
        name=f"{trace_label}:{run_name}",
        inputs={**(inputs or {}), "run_name": run_name},
        run_name=run_name,
        session_id=session_id_from(config, inputs),
    )


def open_root_span(
    root_span: object, trace: RootTrace, config: dict, alog: logging.Logger
) -> None:
    """Tag the session and set the execution attributes on a new root span."""
    from src.services.mlflow.session import tag_session

    tag_session(root_span, trace.session_id)
    set_trace_attributes(root_span, config, alog, run_name=trace.run_name)


def close_root_span(root_span: object, result: object, alog: logging.Logger) -> None:
    """Record the kickoff's result as the root span's outputs."""
    outputs = extract_trace_outputs(result, alog)
    set_outputs = getattr(root_span, "set_outputs", None)
    if outputs and root_span is not None and callable(set_outputs):
        set_outputs(outputs)
