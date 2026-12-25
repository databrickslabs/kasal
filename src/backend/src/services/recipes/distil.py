"""What a finished crew run is distilled into, read without touching the database.

``WorkflowRecipeService`` (``recipes``) mines a run into a recipe: the intent it was
asked for (``build_intent_text`` / ``intent_hash``), and the shape of what it did,
read from its trace spans (``trace_shape``). The exemplar block shown to crew
generation describes a recipe by its agents' roles and its tasks' labels
(``_roles`` / ``_task_names``). All of it is pure, so the rules are testable on
plain values.
"""

import hashlib
import json
from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import List, Optional, Tuple, TypedDict

#: How a failing tool reports itself in a completion span's output. The engine
#: hands the model a string rather than raising, so this text IS the failure —
#: there is no error span type to look for.
_TOOL_ERROR_MARKERS = ("tool error:", '"ok": false', "'ok': false")

#: Keys ``_trace_shape`` returns that inform the MINE-or-SKIP decision but are
#: not columns on WorkflowRecipe. Stripped before the result is written, so
#: adding a new signal here never needs a migration and never silently fails on
#: ``setattr`` of a non-existent attribute.
_SHAPE_SIGNALS = ("distinct_tool_call_count", "guardrail_failure_count")

#: One trace span as the trace service projects it:
#: (event_type, output, created_at, trace_metadata, span_name).
TraceRow = Tuple[object, object, Optional[datetime], object, object]


class TraceShape(TypedDict):
    """Descriptive stats for a run (see ``WorkflowRecipeService._trace_shape``)."""

    # --- persisted columns ---
    tool_names: List[str]
    tool_call_count: int
    error_span_count: int
    span_count: int
    duration_ms: Optional[int]
    # --- decision signals, NOT columns (see _SHAPE_SIGNALS) ---
    distinct_tool_call_count: int
    guardrail_failure_count: int


def _is_tool_error(output: object) -> bool:
    """Whether a tool-completion span carries a failure rather than a result."""
    if isinstance(output, dict):
        content = output.get("content")
    else:
        content = output
    if not isinstance(content, str):
        return False
    lowered = content[:400].lower()
    return any(marker in lowered for marker in _TOOL_ERROR_MARKERS)


def _stable_args(tool_args: object) -> str:
    """A comparable form of a call's arguments, for spotting repeats.

    Sorted so key order cannot make two identical calls look different, and
    truncated because the point is only to tell repeats apart.
    """
    try:
        if isinstance(tool_args, dict):
            return json.dumps(tool_args, sort_keys=True, default=str)[:300]
        return str(tool_args)[:300]
    except Exception:  # noqa: BLE001 — a signature is diagnostics, never fatal
        return ""


def trace_shape(rows: Sequence[TraceRow]) -> TraceShape:
    """The shape of a run, from its trace rows (``WorkflowRecipeService._trace_shape``
    says where each field is read from, and why)."""
    tools: set = set()
    signatures: set = set()
    tool_calls = 0
    errors = 0
    guardrail_failures = 0
    stamps = []
    for event_type, output, created_at, metadata, span_name in rows:
        if created_at is not None:
            stamps.append(created_at)

        span = str(span_name or "")
        # Count a tool call once: every call emits a start AND a completion
        # span, and both carry event_type 'tool_usage'.
        is_completion = "complete" in span or "finish" in span

        if span.endswith("guardrail.failed"):
            guardrail_failures += 1
            errors += 1
        elif event_type and "error" in str(event_type):
            errors += 1
        elif is_completion and _is_tool_error(output):
            errors += 1

        meta = metadata if isinstance(metadata, dict) else {}
        name = meta.get("tool_name")
        if name and not is_completion:
            tools.add(str(name))
            tool_calls += 1
            signatures.add(f"{name}|{_stable_args(meta.get('tool_args'))}")

    duration_ms = None
    if len(stamps) >= 2:
        duration_ms = int((max(stamps) - min(stamps)).total_seconds() * 1000)

    return {
        # --- persisted columns ---
        "tool_names": sorted(tools),
        "tool_call_count": tool_calls,
        "error_span_count": errors,
        "span_count": len(rows),
        "duration_ms": duration_ms,
        # --- decision signals, NOT columns (see _SHAPE_SIGNALS) ---
        "distinct_tool_call_count": len(signatures),
        "guardrail_failure_count": guardrail_failures,
    }


def _roles(agents_yaml: Optional[Mapping[str, object]]) -> List[str]:
    """Agent roles, for a compact exemplar line."""
    return [
        str(a.get("role") or name)
        for name, a in (agents_yaml or {}).items()
        if isinstance(a, dict)
    ]


def _task_names(tasks_yaml: Optional[Mapping[str, object]]) -> List[str]:
    """Short task labels — the first clause of each description, not the whole
    prose, so a two-exemplar block stays a handful of lines rather than pages."""
    names = []
    for name, task in (tasks_yaml or {}).items():
        if not isinstance(task, dict):
            continue
        text = str(task.get("name") or task.get("description") or name)
        names.append(text.split(".")[0][:70])
    return names


def _normalize_intent(text: str) -> str:
    """Collapse whitespace/case so trivially different phrasings hash alike."""
    return " ".join((text or "").lower().split())


def intent_hash(intent_text: str) -> str:
    return hashlib.sha256(_normalize_intent(intent_text).encode("utf-8")).hexdigest()


def build_intent_text(run_name: Optional[str], tasks_yaml: Mapping[str, object]) -> str:
    """What this crew was asked to do, as one string.

    Run name plus each task's description — the run name alone is too coarse
    (several unrelated crews share "Direct User Helper"), and descriptions alone
    lose the user's own framing.
    """
    parts: List[str] = []
    if run_name:
        parts.append(str(run_name))
    parts.extend(
        str(task["description"])
        for task in (tasks_yaml or {}).values()
        if isinstance(task, dict) and task.get("description")
    )
    return "\n".join(parts).strip()
