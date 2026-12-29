"""The request body each wire API takes, built from the LLM's declared fields.

Chat Completions and Responses carry the same intent in different envelopes —
``max_tokens`` against ``max_output_tokens``, ``response_format`` against
``text.format``, nested ``function`` tools against flat ones. Both builders
follow one rule: ``additional_params`` (the untyped escape hatch) goes in
FIRST, so a declared, validated field always wins over a loose dict.

The LLM is read through ``ChatRequestSource`` / ``ResponsesRequestSource`` so
that subclass overrides (``supports_stop_words``, the output-budget clamp)
still apply to the body they shape.
"""

from collections.abc import Mapping
from typing import Protocol

from pydantic import BaseModel

from .prompt_cache import CacheMode, chat_messages_for, without_hints
from .thinking import copied_dict, reasoning_effort_for, thinking_for


class _RequestFields(Protocol):
    """The fields both APIs read."""

    @property
    def model(self) -> str: ...

    @property
    def additional_params(self) -> Mapping[str, object]: ...

    @property
    def temperature(self) -> float | None: ...

    @property
    def reasoning_effort(self) -> str | None: ...

    @property
    def max_tokens(self) -> int | None: ...

    @property
    def max_completion_tokens(self) -> int | None: ...

    @property
    def response_format(self) -> object: ...


class ChatRequestSource(_RequestFields, Protocol):
    """What a Chat Completions body is built from."""

    @property
    def top_p(self) -> float | None: ...

    @property
    def frequency_penalty(self) -> float | None: ...

    @property
    def presence_penalty(self) -> float | None: ...

    @property
    def stop(self) -> list[str] | None: ...

    @property
    def thinking_budget_tokens(self) -> int | None: ...

    @property
    def thinking_effort(self) -> str | None: ...

    def supports_stop_words(self) -> bool: ...

    def _prompt_cache_mode(self) -> CacheMode | None: ...

    def _clamp_output_budget(self, params: dict[str, object]) -> None: ...


class ResponsesRequestSource(_RequestFields, Protocol):
    """What a Responses body is built from."""

    @property
    def instructions(self) -> str | None: ...

    @property
    def store(self) -> bool | None: ...

    @property
    def auto_chain(self) -> bool: ...

    @property
    def _last_response_id(self) -> str | None: ...


def chat_response_format(fmt: object) -> object:
    """``response_format`` for Chat Completions: a pydantic model becomes its
    ``json_schema`` envelope; anything else is sent as given (None: nothing)."""
    if isinstance(fmt, type) and issubclass(fmt, BaseModel):
        return {
            "type": "json_schema",
            "json_schema": {
                "name": fmt.__name__,
                "schema": fmt.model_json_schema(),
            },
        }
    return fmt


def chat_completion_body(
    llm: ChatRequestSource,
    messages: list[dict[str, object]],
    tools: list[dict[str, object]] | None,
) -> dict[str, object]:
    """The ``chat.completions.create`` kwargs for one round."""
    params: dict[str, object] = {
        "model": llm.model,
        "messages": chat_messages_for(llm._prompt_cache_mode(), messages),
    }
    # The escape hatch goes in FIRST so the declared fields below override
    # it. A typed, validated field must not be silently displaced by a loose
    # dict — and it is the order CrewAI's native provider uses
    # (providers/openai/completion.py: update(additional_params), then
    # per-field `if is not None`). Merging it last, as this did, meant the
    # only way to set a parameter also became the only way to break one.
    params.update(llm.additional_params)
    params.update(
        {
            key: value
            for key, value in (
                ("temperature", llm.temperature),
                ("top_p", llm.top_p),
                ("frequency_penalty", llm.frequency_penalty),
                ("presence_penalty", llm.presence_penalty),
                (
                    "reasoning_effort",
                    reasoning_effort_for(llm.model, llm.reasoning_effort, tools),
                ),
                ("stop", llm.stop if llm.supports_stop_words() else None),
                ("tools", tools),
            )
            if value is not None
        }
    )
    if llm.max_completion_tokens is not None:
        params["max_completion_tokens"] = llm.max_completion_tokens
    elif llm.max_tokens is not None:
        params["max_tokens"] = llm.max_tokens
    # Anthropic extended thinking. Emitted AFTER max_tokens because the
    # endpoint requires `max_tokens > budget_tokens` and will 400 otherwise —
    # this raises max_tokens to fit rather than letting a valid budget fail.
    #
    # Goes in `extra_body`, NOT as a top-level kwarg: the OpenAI SDK validates
    # its signature and raises "Completions.create() got an unexpected keyword
    # argument 'thinking'" before any request is made. `extra_body` is the
    # SDK's documented passthrough and is what the Databricks docs use.
    thinking = thinking_for(
        llm.model, llm.thinking_budget_tokens, llm.thinking_effort, params
    )
    if thinking is not None:
        extra_body = copied_dict(params, "extra_body")
        extra_body["thinking"] = thinking
        params["extra_body"] = extra_body
    response_format = chat_response_format(llm.response_format)
    if response_format is not None:
        params["response_format"] = response_format
    # Last, so it sees the final message list and any max_tokens supplied
    # through additional_params.
    llm._clamp_output_budget(params)
    return params


def responses_text_format(fmt: object) -> dict[str, object] | None:
    """``response_format`` as the Responses API's ``text.format``.

    Same intent as the ``response_format`` param on chat completions, but the
    two APIs disagree on the envelope: completions nests the schema under
    ``json_schema``, Responses puts ``name``/``schema`` at the top level of
    the format object. ``strict`` is what makes a required field actually
    required rather than a suggestion.

    Without this, ``response_format`` was accepted on the LLM and then never
    sent for anything on the Responses API — the whole GPT-5/Codex family.
    A schema that does not reach the endpoint is indistinguishable from no
    schema, so a caller ends up trusting fields the model was never obliged
    to return.

    Accepts what callers actually set: a pydantic model, a dict already in
    Responses shape, or one in completions shape (unwrapped here rather than
    ignored, since copying the chat-completions form is the easy mistake).
    Returns None only when nothing was requested or the dict is in neither
    shape — and then no ``text`` param is sent at all.
    """
    if isinstance(fmt, type) and issubclass(fmt, BaseModel):
        return {
            "type": "json_schema",
            "name": fmt.__name__,
            "schema": fmt.model_json_schema(),
            "strict": True,
        }
    if not isinstance(fmt, dict):
        return None
    # Already a Responses-shaped format object.
    if "schema" in fmt or fmt.get("type") == "json_object":
        return fmt
    # A completions-shaped one — unwrap the nested envelope.
    nested = fmt.get("json_schema")
    if isinstance(nested, dict) and "schema" in nested:
        return {
            "type": "json_schema",
            "name": nested.get("name", "response"),
            "schema": nested["schema"],
            "strict": nested.get("strict", True),
        }
    return None


def _responses_tool(tool: Mapping[str, object]) -> Mapping[str, object]:
    """A chat-shaped function tool flattened the Responses way; others as given."""
    function = tool.get("function")
    if tool.get("type") != "function" or not isinstance(function, Mapping):
        return tool
    return {
        "type": "function",
        "name": function["name"],
        "description": function.get("description", ""),
        "parameters": function.get("parameters", {}),
    }


def _chaining_fields(llm: ResponsesRequestSource) -> dict[str, object]:
    """Instructions, storage and the previous response this one continues."""
    fields: dict[str, object] = {}
    if llm.instructions is not None:
        fields["instructions"] = llm.instructions
    if llm.store is not None:
        fields["store"] = llm.store
    if llm.auto_chain and llm._last_response_id:
        fields["previous_response_id"] = llm._last_response_id
    return fields


def _generation_fields(llm: ResponsesRequestSource) -> dict[str, object]:
    """Output allowance, temperature and reasoning effort, the Responses way."""
    fields: dict[str, object] = {}
    if llm.max_completion_tokens or llm.max_tokens:
        fields["max_output_tokens"] = llm.max_completion_tokens or llm.max_tokens
    if llm.temperature is not None:
        fields["temperature"] = llm.temperature
    if llm.reasoning_effort is not None:
        fields["reasoning"] = {"effort": llm.reasoning_effort}
    return fields


def responses_body(
    llm: ResponsesRequestSource,
    messages: list[dict[str, object]],
    tools: list[dict[str, object]] | None,
) -> dict[str, object]:
    """The ``responses.create`` kwargs for one round.

    Cache hints are stripped unconditionally: Databricks documents no
    ``cache_control`` on this API.
    """
    params: dict[str, object] = {"model": llm.model, "input": without_hints(messages)}
    # First, for the same reason as the chat path: declared fields win.
    params.update(llm.additional_params)
    params.update(_chaining_fields(llm))
    params.update(_generation_fields(llm))
    # Structured output, spelled the Responses way. The chat-completions path
    # sends `response_format`; this API takes `text.format` with the schema
    # inline. Without this branch `response_format` was accepted on the LLM
    # and then silently dropped for the whole GPT-5/Codex family — which is
    # indistinguishable from having no schema at all, and is how a caller
    # ends up trusting fields the model never had to return.
    text_format = responses_text_format(llm.response_format)
    if text_format is not None:
        params["text"] = {"format": text_format}
    if tools:
        params["tools"] = [_responses_tool(tool) for tool in tools]
    return params
