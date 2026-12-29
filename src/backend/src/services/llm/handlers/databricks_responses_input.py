"""Chat Completions messages rewritten as Responses API input items.

``DatabricksResponsesLLM`` builds its request from the conversation the agent
runtime keeps, which is in Chat Completions shape. The Responses API takes a
different schema and rejects what does not fit it with a 400; ``sanitise_input``
is the one rewrite every request goes through.
"""

from collections.abc import Iterable
from typing import TypedDict

#: The Responses API rejects an ``input[].id`` longer than this.
MAX_INPUT_ID_LENGTH = 64


class _ChatFunction(TypedDict, total=False):
    """``function`` of a Chat Completions tool call."""

    name: str
    arguments: str


class _ChatToolCall(TypedDict, total=False):
    """One entry of a Chat Completions assistant message's ``tool_calls``."""

    id: str
    function: _ChatFunction


def _scrub(item: dict[str, object]) -> None:
    """Drop or trim the fields the Responses API rejects on any input item."""
    # CrewAI's executor stamps a top-level ``cache_breakpoint`` flag on
    # messages for prompt caching (crewai.llms.cache.mark_cache_breakpoint).
    # Only Claude's native caching understands it; the Responses API
    # rejects it with 400 "Unknown parameter: 'input[N].cache_breakpoint'".
    # Strip it here — the sibling handlers (databricks_retry_llm and the
    # exported-app databricks_llm) do the same for chat completions.
    item.pop("cache_breakpoint", None)

    # Drop an empty ``name``. CrewAI can emit a message with
    # ``name=""``; the Responses API rejects it with 400
    # "Invalid 'input[N].name': empty string. Expected a string with
    # minimum length 1". The field is optional, so omit it when blank.
    if "name" in item and not item["name"]:
        item.pop("name", None)

    # Truncate oversized IDs
    item_id = item.get("id")
    if isinstance(item_id, str) and len(item_id) > MAX_INPUT_ID_LENGTH:
        item["id"] = item_id[:MAX_INPUT_ID_LENGTH]


def _function_call_output(
    item: dict[str, object], dropped_call_ids: set[str]
) -> list[object]:
    """A ``role: "tool"`` message as a ``function_call_output`` item."""
    call_id = item.get("tool_call_id", "")
    if call_id in dropped_call_ids:
        # Its function_call was dropped for a blank name; a
        # function_call_output with no matching call is a 400.
        return []
    output = item.get("content", "")
    if output is None:
        output = ""
    return [{"type": "function_call_output", "call_id": call_id, "output": str(output)}]


def _function_calls(
    tool_calls: Iterable[_ChatToolCall], dropped_call_ids: set[str]
) -> list[object]:
    """An assistant message's ``tool_calls`` as ``function_call`` items."""
    calls: list[object] = []
    for tc in tool_calls:
        func = tc.get("function", {})
        name = func.get("name", "")
        if not name:
            # Cannot send a function_call with a blank name;
            # drop it and remember to drop its output too.
            dropped_call_ids.add(tc.get("id", ""))
            continue
        calls.append(
            {
                "type": "function_call",
                "call_id": tc.get("id", ""),
                "name": name,
                "arguments": func.get("arguments", "{}"),
            }
        )
    return calls


def _sanitise_item(item: object, dropped_call_ids: set[str]) -> list[object]:
    """What one input item becomes on the wire: none, one, or several items."""
    if not isinstance(item, dict):
        return [item]
    entry = dict(item)  # shallow copy
    _scrub(entry)

    role = entry.get("role")
    # Convert role:"tool" → function_call_output
    if role == "tool":
        return _function_call_output(entry, dropped_call_ids)
    # Convert assistant tool_calls → function_call items
    if role == "assistant" and "tool_calls" in entry:
        return _function_calls(entry.get("tool_calls", []), dropped_call_ids)

    # Replace null content with empty string
    if "content" in entry and entry["content"] is None:
        entry["content"] = ""
    return [entry]


def sanitise_input(items: Iterable[object]) -> list[object]:
    """Rewrite Chat Completions messages into Responses API input items.

    CrewAI's executor builds messages in Chat Completions format
    (role: assistant/tool with tool_calls), but the Responses API
    uses a different schema:
      - assistant tool calls → function_call items
      - tool results (role: "tool") → function_call_output items
      - content: null is rejected → use empty string
      - id fields max 64 chars

    A tool call with a blank function name cannot be sent: the Responses
    API requires input[].name (min length 1) on a function_call. Track any
    we drop so their matching function_call_output is dropped too — an
    orphaned output ("No tool call found for call_id …") is just a
    different 400. With the delegated-call shape now matching the transport
    (see ``DatabricksResponsesLLM._delegate``), a blank name should not arise;
    this is the belt-and-suspenders that stops one from failing the run.
    """
    sanitised: list[object] = []
    dropped_call_ids: set[str] = set()
    for item in items:
        sanitised.extend(_sanitise_item(item, dropped_call_ids))
    return sanitised
