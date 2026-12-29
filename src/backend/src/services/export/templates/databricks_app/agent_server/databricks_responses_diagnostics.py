"""Debug lines for ``DatabricksResponsesLLM``'s Responses API round-trips.

Every request and response is logged with tool counts, output item types and
phase values so tool-calling issues can be diagnosed from crew.log.
"""

import json
import logging
from collections.abc import Iterable, Mapping, Sequence

# Use the "crew" logger so messages appear in crew.log alongside other
# subprocess output (the root logger is set to WARNING in subprocesses).
logger = logging.getLogger("crew")


def _items(value: object) -> list[object]:
    """``value`` when it is a list of request items, else no items."""
    return list(value) if isinstance(value, list) else []


def log_request(params: Mapping[str, object], *, with_tool_schemas: bool) -> None:
    """Log outgoing request details for debugging tool-calling issues.

    ``with_tool_schemas`` also logs each tool's full schema (500 chars at most);
    the handler asks for that once per instance, since the request line already
    carries the tool names.
    """
    tools = _items(params.get("tools"))
    tool_names = [t.get("name", "?") for t in tools if isinstance(t, dict)]

    logger.info(
        "[DatabricksCodex] Responses API request: model=%s, input_items=%d, "
        "tools=%d%s, tool_choice=%s, has_instructions=%s",
        params.get("model", "?"),
        len(_items(params.get("input"))),
        len(tools),
        f" ({', '.join(tool_names)})" if tool_names else "",
        params.get("tool_choice", "not set"),
        bool(params.get("instructions")),
    )

    if with_tool_schemas:
        for i, tool in enumerate(tools):
            logger.info(
                "[DatabricksCodex] Tool[%d] schema: %s",
                i,
                json.dumps(tool, default=str)[:500],
            )


def _output_types_and_phases(response: object) -> tuple[list[object], list[object]]:
    """The ``type`` of every output item, and the phases those items carry."""
    output_types: list[object] = []
    phases: list[object] = []
    output = getattr(response, "output", None)
    if output and isinstance(output, Iterable):
        for item in output:
            output_types.append(getattr(item, "type", "unknown"))
            phase = getattr(item, "phase", None)
            if phase:
                phases.append(phase)
    return output_types, phases


def log_response(
    response: object, function_calls: Sequence[Mapping[str, object]]
) -> None:
    """Log response details for debugging: its output items, phases, text and
    ``function_calls`` (the calls the handler extracted from it)."""
    output_types, phases = _output_types_and_phases(response)
    output_text = getattr(response, "output_text", None)
    text = output_text if isinstance(output_text, str) else ""

    logger.info(
        "[DatabricksCodex] Responses API response: output_items=%s, "
        "function_calls=%d, text_len=%d, phases=%s, status=%s",
        output_types,
        len(function_calls),
        len(text),
        phases or "none",
        getattr(response, "status", "unknown"),
    )

    # Log first 200 chars of text output for quick debugging
    if 0 < len(text) < 500:
        logger.info("[DatabricksCodex] Response text: %s", text[:200])

    # Log function call details if any
    for i, fc in enumerate(function_calls):
        logger.info(
            "[DatabricksCodex] Function call[%d]: name=%s, args=%s",
            i,
            fc.get("name", "?"),
            str(fc.get("arguments", ""))[:200],
        )
