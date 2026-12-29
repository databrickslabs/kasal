"""Step 10 of subprocess MLflow setup: log every ``litellm.completion`` call.

``install_litellm_call_tracking`` wraps ``litellm.completion`` so each call is
logged to the run log (start, duration, and what came back) and runs inside a
fallback MLflow span. The wrapper never changes what the call returns or raises,
and it makes the call once.

Only what goes through the ``litellm`` module is seen here: the agent runtime
calls models through Kasal's own transport (see ``src/backend/CLAUDE.md``,
"LLM layering").
"""

from __future__ import annotations

import logging
import time
from functools import wraps
from typing import Callable, List, ParamSpec, TypeVar

P = ParamSpec("P")
R = TypeVar("R")


def install_litellm_call_tracking(alog: logging.Logger) -> None:
    """Wrap ``litellm.completion`` to log every call and its response."""
    import litellm

    litellm.completion = _tracked(litellm.completion, alog)
    alog.info("[SUBPROCESS] LiteLLM call tracking enabled (with fallback MLflow span)")


def _tracked(original: Callable[P, R], alog: logging.Logger) -> Callable[P, R]:
    """``original`` with each call logged and run inside a fallback MLflow span."""

    @wraps(original)
    def tracked_completion(*args: P.args, **kwargs: P.kwargs) -> R:
        model = kwargs.get("model", "unknown")
        started = time.time()
        alog.info("[SUBPROCESS] LiteLLM call START - Model: %s", model)
        _log_last_active_trace_id(alog, "pre-call")
        try:
            result = _call_in_span(original, model, alog, *args, **kwargs)
        except Exception as llm_err:
            alog.error(
                "[SUBPROCESS] LiteLLM call FAILED - Model: %s, Duration: %.2fs, "
                "Error: %s",
                model,
                time.time() - started,
                str(llm_err)[:500],
            )
            raise
        duration = time.time() - started
        _log_last_active_trace_id(alog, "post-call")
        try:
            _log_llm_response(result, model, duration, alog)
        except TypeError as log_err:
            # A response whose ``choices`` or ``content`` has no length.
            alog.warning("[SUBPROCESS] Could not log response details: %s", log_err)
        alog.info(
            "[SUBPROCESS] LiteLLM call COMPLETED - Model: %s, Duration: %.2fs",
            model,
            duration,
        )
        return result

    return tracked_completion


def _call_in_span(
    original: Callable[P, R],
    model: object,
    alog: logging.Logger,
    /,
    *args: P.args,
    **kwargs: P.kwargs,
) -> R:
    """Make the call inside a fallback MLflow span, and make it once.

    A span that cannot be opened (an error naming mlflow or the span) runs the
    call without one; any other setup error is raised. Once the call has been
    made its own error is raised as it is, and a span that fails to close keeps
    the call's result.
    """
    outcome: List[R] = []
    called = False
    try:
        import mlflow as _ml

        with _ml.start_span(name=f"litellm.completion:{model}") as span:
            span.set_attribute("model", model)
            span.set_attribute("mlflow_span_fallback", True)
            called = True
            outcome.append(original(*args, **kwargs))
    except Exception as span_err:
        if outcome:
            alog.warning("[SUBPROCESS] Fallback MLflow span failed: %s", span_err)
            return outcome[0]
        message = str(span_err).lower()
        if called or ("mlflow" not in message and "span" not in message):
            raise
        alog.warning("[SUBPROCESS] Fallback MLflow span failed: %s", span_err)
        return original(*args, **kwargs)
    return outcome[0]


def _log_last_active_trace_id(alog: logging.Logger, phase: str) -> None:
    """Log MLflow's last active trace id around an LLM call (``phase``)."""
    import mlflow as _ml_trace

    get_last = getattr(
        getattr(_ml_trace, "tracing", None),
        "get_last_active_trace_id",
        None,
    )
    if callable(get_last):
        alog.info("[SUBPROCESS] - Last active trace id (%s): %s", phase, get_last())


def _log_llm_response(
    result: object, model: object, llm_duration: float, alog: logging.Logger
) -> None:
    """Log whether an LLM response carries content, and why not when it does not."""
    if result is None:
        alog.error(
            "[SUBPROCESS] LLM Response is None - Model: %s, Duration: %.2fs",
            model,
            llm_duration,
        )
        return
    choices = getattr(result, "choices", None)
    if choices is None:
        alog.error(
            "[SUBPROCESS] LLM Response has no 'choices' - Model: %s, "
            "Duration: %.2fs, Type: %s",
            model,
            llm_duration,
            type(result),
        )
        return
    if len(choices) == 0:
        alog.error(
            "[SUBPROCESS] LLM Response 'choices' is empty - Model: %s, Duration: %.2fs",
            model,
            llm_duration,
        )
        return
    message = getattr(choices[0], "message", None)
    if message is None:
        alog.error(
            "[SUBPROCESS] LLM Response choice has no 'message' - "
            "Model: %s, Duration: %.2fs",
            model,
            llm_duration,
        )
        return
    _log_message_content(message, model, llm_duration, alog)


def _log_message_content(
    message: object, model: object, llm_duration: float, alog: logging.Logger
) -> None:
    """Log the response message's content length, or its reasoning when empty."""
    content = getattr(message, "content", None)
    if content is None or content == "":
        alog.error(
            "[SUBPROCESS] LLM Response content is None/empty - "
            "Model: %s, Duration: %.2fs",
            model,
            llm_duration,
        )
        reasoning = getattr(message, "reasoning_content", None)
        if reasoning:
            alog.info(
                "[SUBPROCESS] LLM has reasoning_content: %s...", str(reasoning)[:200]
            )
        return
    alog.info(
        "[SUBPROCESS] LLM Response OK - Model: %s, Content length: %d, "
        "Duration: %.2fs",
        model,
        len(content),
        llm_duration,
    )
