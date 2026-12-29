"""The one direct litellm call in Kasal, and its file logging.

``LLMManager.completion_with_usage`` calls ``litellm.completion`` itself, with
the auth, base and model ``configure_kasal_llm`` resolved, because it needs
what the engine's ``call`` discards: STRUCTURED content blocks (to mark a
stable prompt prefix with ``cache_control``) and the ``usage`` block back (to
see ``cache_read_input_tokens``). Every other LLM call goes through the engine.

``LiteLLMFileLogger`` writes that path's successes and failures to llm.log; the
manager registers it on litellm's callbacks.
"""

import asyncio
import logging
import time
from collections.abc import Mapping, Sequence
from datetime import datetime

import litellm
from litellm import CustomLogger

from src.core.llm.transport import OpenAICompletion
from src.services.llm.call_options import usage_auth
from src.services.llm.handlers.databricks_payload import (
    sanitize_messages_for_databricks,
)

# The manager's logger, on purpose: its llm.log handler and DEBUG level are
# where these lines have always been written.
logger = logging.getLogger("src.services.llm.manager")


def _seconds_between(start_time: object, end_time: object) -> float:
    """The call's duration, when litellm reported both ends as datetimes."""
    if isinstance(start_time, datetime) and isinstance(end_time, datetime):
        return (end_time - start_time).total_seconds()
    return 0


class LiteLLMFileLogger(CustomLogger):
    """Logs LiteLLM calls to the llm.log file using the manager's logger."""

    def log_success_event(
        self,
        kwargs: Mapping[str, object],
        response_obj: object,
        start_time: object,
        end_time: object,
    ) -> None:
        model = kwargs.get("model", "unknown")
        duration = _seconds_between(start_time, end_time)
        usage: dict[str, object] = {}
        response_usage = getattr(response_obj, "usage", None)
        if response_usage:
            usage = {
                "prompt_tokens": getattr(response_usage, "prompt_tokens", 0),
                "completion_tokens": getattr(response_usage, "completion_tokens", 0),
                "total_tokens": getattr(response_usage, "total_tokens", 0),
            }
        logger.info(
            "LLM success: model=%s, duration=%.2fs, usage=%s", model, duration, usage
        )

    def log_failure_event(
        self,
        kwargs: Mapping[str, object],
        response_obj: object,
        start_time: object,
        end_time: object,
    ) -> None:
        model = kwargs.get("model", "unknown")
        exception = kwargs.get("exception", "unknown error")
        logger.error("LLM failure: model=%s, error=%s", model, exception)

    async def async_log_success_event(
        self,
        kwargs: Mapping[str, object],
        response_obj: object,
        start_time: object,
        end_time: object,
    ) -> None:
        self.log_success_event(kwargs, response_obj, start_time, end_time)

    async def async_log_failure_event(
        self,
        kwargs: Mapping[str, object],
        response_obj: object,
        start_time: object,
        end_time: object,
    ) -> None:
        self.log_failure_event(kwargs, response_obj, start_time, end_time)


# Create logger instance
litellm_file_logger = LiteLLMFileLogger()


def _reply_content(response: object) -> str:
    """The first choice's message text, or ``""`` when the reply has none."""
    choices = getattr(response, "choices", None)
    if not isinstance(choices, Sequence) or not choices:
        return ""
    content = getattr(getattr(choices[0], "message", None), "content", None)
    return content if isinstance(content, str) else ""


def _usage_dict(usage: object) -> dict[str, object]:
    """The reply's ``usage`` block as a plain dict (empty when it has none)."""
    model_dump = getattr(usage, "model_dump", None)
    dumped = model_dump() if callable(model_dump) else usage
    if isinstance(dumped, Mapping):
        return {str(key): value for key, value in dumped.items()}
    return {}


async def complete_with_usage(
    llm: OpenAICompletion,
    messages: list[dict[str, object]],
    model: str,
    temperature: float,
    limits: Mapping[str, object],
) -> dict[str, object]:
    """``{"content": str, "usage": dict}`` for ``messages``, via litellm.

    ``llm`` is the configured LLM whose resolved transport params (OBO/SPN/PAT
    auth, base, model) the call reuses without forking that resolution;
    ``limits`` are its headers and output budget (``usage_limits``). ``messages``
    items may carry a plain string ``content`` or a list of content-part dicts
    (litellm/Anthropic structured format).
    """
    call_kwargs: dict[str, object] = {
        "model": getattr(llm, "model", None) or model,
        "messages": messages,
        "temperature": temperature,
    }
    call_kwargs.update(usage_auth(llm, model))
    call_kwargs.update(limits)

    # A litellm.completion monkey patch used to sanitize messages for Databricks
    # on this call's behalf; that patch is gone, so apply the sanitizer
    # explicitly — Databricks rejects assistant messages whose content is empty
    # while carrying tool_calls.
    sanitize_messages_for_databricks(messages)

    start_time = time.time()
    resp = await asyncio.to_thread(lambda: litellm.completion(**call_kwargs))
    duration = time.time() - start_time

    content = _reply_content(resp)
    usage = _usage_dict(getattr(resp, "usage", None))
    cache_read = (
        usage.get("cache_read_input_tokens") or usage.get("cache_read_tokens") or 0
    )
    logger.info(
        "LLM completion_with_usage: model=%s, duration=%.2fs, "
        "response_length=%d, cache_read_input_tokens=%s",
        model,
        duration,
        len(content),
        cache_read,
    )
    return {"content": content, "usage": usage}
