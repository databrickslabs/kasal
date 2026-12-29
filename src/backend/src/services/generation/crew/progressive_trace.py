"""The MLflow root trace around one streamed crew generation.

Both steps are best-effort: a generation never fails because it could not be
traced. Neither MLflow helper raises once imported — ``start_root_trace`` is a
context manager whose body runs only on entry, and ``set_root_span_outputs``
swallows its own errors — so the one failure to absorb here is MLflow's tracing
module not importing at all.
"""

import logging
from contextlib import nullcontext
from typing import ContextManager, Dict

from src.schemas.crew import CrewStreamingRequest

logger = logging.getLogger(__name__)


def trace_context(
    request: CrewStreamingRequest, mlflow_enabled: bool
) -> ContextManager[object]:
    """The root trace span for the generation, or a no-op when tracing is off."""
    if not mlflow_enabled:
        return nullcontext()
    try:
        from src.services.mlflow.tracing import start_root_trace

        return start_root_trace(
            "crew_generation",
            inputs={
                "prompt": request.prompt,
                "model": request.model or "default",
            },
        )
    except ImportError as exc:
        logger.debug("Crew generation is not traced: %s", exc)
        return nullcontext()


def set_trace_outputs(root_span: object, data: Dict[str, object]) -> None:
    """Populate the trace response, which otherwise shows null."""
    try:
        from src.services.mlflow.mlflow_parent_setup import set_root_span_outputs
    except ImportError as exc:
        logger.debug("Could not set the root span outputs: %s", exc)
        return
    set_root_span_outputs(root_span, data)
