"""Shape a chat request the way Databricks serving endpoints accept it.

``DatabricksRetryLLM`` runs every request through these before it is sent: on
the sync path (``call``) and the async one (``acall``). They used to live inside
a ``litellm.completion`` monkey patch, which the engine bypasses, so they now run
on the path requests actually take (see ``src/backend/CLAUDE.md``, "LLM
layering").

Every function here changes the list or dict it is given IN PLACE, so a caller
holding a reference to the original (for example after a shallow dict copy) sees
the fix too.
"""

import logging
from typing import Dict, List, Optional, TypeVar, Union

from src.core.llm.transport.budget import TOOL_CALL_PLACEHOLDER
from src.core.logger import get_logger

logger = get_logger(__name__)

# Placeholder injected into tool-call-only assistant HISTORY messages: the
# Databricks API rejects assistant messages whose content is empty when they
# carry tool_calls (see sanitize_messages_for_databricks). After many tool turns
# the model (Haiku especially) can MIMIC the pattern and emit this placeholder as
# its actual final text answer (observed: crews answering literally "Calling
# tools."). Any response that is just this placeholder is therefore treated as
# EMPTY and retried with a corrective nudge. The literal lives in the transport
# (``TOOL_CALL_PLACEHOLDER``), which also needs it: a degraded partial answer must
# never be this placeholder.
PLACEHOLDER_NUDGE = (
    'Your previous reply was just "Calling tools." — that is a placeholder, '
    "not an answer. Using the tool results already gathered above, write your "
    "complete final answer now. Do not repeat that phrase."
)

_CONTINUE_PROMPT = "Please continue with your response."

#: Whatever the caller passed in comes back, fixed in place: a message list, or
#: anything else untouched.
_Payload = TypeVar("_Payload")

#: A chat request's messages, as ``LLM.call`` takes them.
ChatMessages = Union[str, List[Dict[str, object]]]


def is_placeholder_response(response: object) -> bool:
    """True when the model's text answer is only the tool-call placeholder."""
    if not isinstance(response, str):
        return False
    return response.strip().rstrip(".").strip().lower() == "calling tools"


def append_placeholder_nudge(messages: object) -> None:
    """Append the corrective nudge (once) so the retry breaks the mimicry."""
    if not isinstance(messages, list):
        return
    last = messages[-1] if messages else None
    if isinstance(last, dict) and last.get("content") == PLACEHOLDER_NUDGE:
        return
    messages.append({"role": "user", "content": PLACEHOLDER_NUDGE})


def _accepted_message(msg: object) -> Optional[object]:
    """``msg`` as Databricks accepts it, or None when it must be dropped.

    An assistant message with no content is rejected. With tool calls it gets
    the placeholder text; without them it carries nothing and is dropped. Every
    other message is returned as it is (the same object).
    """
    if not isinstance(msg, dict) or msg.get("role") != "assistant":
        return msg
    content = msg.get("content")
    if not (content is None or (isinstance(content, str) and not content.strip())):
        return msg
    if msg.get("tool_calls"):
        return {**msg, "content": TOOL_CALL_PLACEHOLDER}
    return None


def sanitize_messages_for_databricks(messages: _Payload) -> _Payload:
    """Fix messages that would be rejected by the Databricks API.

    Databricks (Claude-based endpoints) rejects:
    1. Assistant messages where ``content`` is None/empty when the message also
       carries ``tool_calls``
    2. Conversations that end with an assistant message (Claude requires ending
       with a user message)

    CrewAI's retry logic can produce such messages when a tool-call-only response
    fails validation and is re-sent as conversation history.

    Modifies the list **in place** and returns the same list.
    """
    if not messages or not isinstance(messages, list):
        return messages

    # CrewAI's top-level ``cache_breakpoint`` hint is NOT stripped here. The
    # transport owns it (core/llm/transport/prompt_cache.py): for
    # Databricks-hosted Claude it becomes a cache_control marker on the task
    # prompt, for every other endpoint it is removed before the request.
    # Stripping it here, first, cost Claude that breakpoint.
    kept = [m for m in map(_accepted_message, messages) if m is not None]
    messages[:] = kept

    # Claude models through Databricks do not support "assistant message
    # prefill": a conversation MUST end with a user message. If the last message
    # is from the assistant, add a continuation prompt.
    last = messages[-1] if messages else None
    if isinstance(last, dict) and last.get("role") == "assistant":
        logger.info(
            "[DatabricksRetryLLM] Claude model detected: conversation ends with assistant message. "
            "Adding user continuation prompt to satisfy Claude API requirements."
        )
        messages.append({"role": "user", "content": _CONTINUE_PROMPT})

    return messages


def fix_message_format_for_llama(
    messages: ChatMessages, model: str, log: logging.Logger
) -> ChatMessages:
    """End a Llama conversation on a user turn.

    Llama 4 (like Mistral) requires:
    1. Messages to alternate between user and assistant
    2. Last message should be 'user' role (not 'assistant')

    This fix is NOT applied to other models (Claude, Qwen, DBRX, etc.)
    which have their own message format requirements. ``model`` is the name
    the LLM was built with; ``log`` is the crew logger the line goes to.

    Returns a new list when a continuation prompt is added, else ``messages``.
    """
    if not messages or not isinstance(messages, list):
        return messages

    # Only apply fix for Llama models - other models (Claude, Qwen, etc.) don't need it
    if "llama" not in model.lower():
        return messages

    # Check if last message is 'assistant' - Llama doesn't like this
    if messages[-1].get("role") == "assistant":
        log.info(
            "[DatabricksRetryLLM] Fixing message format for Llama: adding user continuation prompt"
        )
        return [*messages, {"role": "user", "content": _CONTINUE_PROMPT}]

    return messages


def resolve_schema_refs(schema: object) -> object:
    """Recursively resolve ``$ref`` references in a JSON Schema and remove ``$defs``.

    Gemini models served via Databricks reject tool parameter schemas that
    contain ``$defs`` and ``$ref`` (standard JSON Schema features). This helper
    inlines every ``$ref`` and strips ``$defs`` so the schema is self-contained.
    """
    if not isinstance(schema, dict):
        return schema

    found = schema.get("$defs") or schema.get("definitions") or {}
    defs: Dict[object, object] = found if isinstance(found, dict) else {}

    def _resolve(node: object) -> object:
        if isinstance(node, dict):
            return _resolve_dict(node)
        if isinstance(node, list):
            return [_resolve(item) for item in node]
        return node

    def _resolve_dict(node: Dict[object, object]) -> Dict[object, object]:
        if "$ref" not in node:
            return {
                k: _resolve(v)
                for k, v in node.items()
                if k not in ("$defs", "definitions")
            }
        ref = node["$ref"]  # e.g. "#/$defs/Foo"
        ref_name = ref.rsplit("/", 1)[-1] if isinstance(ref, str) else ""
        resolved = _resolve(defs.get(ref_name, {}))
        # Merge any sibling keys (e.g. description) with the resolved def
        return {
            **(resolved if isinstance(resolved, dict) else {}),
            **{k: v for k, v in node.items() if k != "$ref"},
        }

    return _resolve(schema)


def is_gemini_model(model: str) -> bool:
    """Check whether a model name refers to a Gemini model on Databricks."""
    if not model:
        return False
    return "gemini" in model.lower()


def merge_system_messages_for_gemini(messages: _Payload, model: str) -> _Payload:
    """Merge multiple system messages into one for Gemini models.

    Gemini models on Databricks reject conversations with more than one system
    prompt. CrewAI builds messages with multiple system entries (agent backstory,
    task instructions, etc.). This helper collapses them into a single system
    message placed at the start of the list.

    Modifies ``messages`` **in place** and returns it.
    """
    if not messages or not isinstance(messages, list) or not is_gemini_model(model):
        return messages

    system_contents = []
    non_system = []
    for msg in messages:
        if isinstance(msg, dict) and msg.get("role") == "system":
            content = msg.get("content", "")
            if content:
                system_contents.append(
                    content if isinstance(content, str) else str(content)
                )
        else:
            non_system.append(msg)

    if len(system_contents) <= 1:
        # Zero or one system message – nothing to merge
        return messages

    logger.info(
        "[Gemini] Merging %d system messages into one (%d chars total)",
        len(system_contents),
        sum(len(c) for c in system_contents),
    )

    merged = {"role": "system", "content": "\n\n".join(system_contents)}
    messages[:] = [merged, *non_system]
    return messages


def strip_tool_strict(tools: object) -> None:
    """Remove ``strict`` from tool function schemas.

    CrewAI's tool converter (``crewai.utilities.agent_utils``) stamps
    ``"strict": True`` inside every tool's ``function`` schema. Databricks
    serving endpoints reject it with 400
    ``tools.0.custom.strict: Extra inputs are not permitted`` (the gateway
    surfaces the ``function`` variant as ``custom``). ``strict`` only tightens
    argument validation, so dropping it is safe. Modifies the list in place.
    This handler serves only Databricks endpoints, so no provider that honours
    ``strict`` is affected.
    """
    if not tools or not isinstance(tools, list):
        return
    for tool in tools:
        if not isinstance(tool, dict):
            continue
        func = tool.get("function")
        if isinstance(func, dict):
            func.pop("strict", None)
        # Some converters place it at the top level; drop that too.
        tool.pop("strict", None)


def sanitize_tools_for_gemini(tools: object, model: str) -> None:
    """Remove ``$defs``/``$ref`` from tool function schemas for Gemini models.

    Modifies the tools list **in place** when the model is Gemini.
    """
    if not tools or not isinstance(tools, list) or not is_gemini_model(model):
        return

    for tool in tools:
        func = tool.get("function") if isinstance(tool, dict) else None
        if not isinstance(func, dict):
            continue
        params = func.get("parameters")
        if isinstance(params, dict) and (
            "$defs" in params or "$ref" in params or "definitions" in params
        ):
            func["parameters"] = resolve_schema_refs(params)
