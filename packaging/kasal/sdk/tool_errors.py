"""Whether a run's tools reported a failure in their answers.

A tool that cannot do its work returns a description of the failure as its
answer, and the run still ends ``COMPLETED``. ``tool_errors`` recognises these
answers, and no others:

=====================================  =========================================
Answer                                 Returned by
=====================================  =========================================
``{"error": "<text>"}`` and nothing    pipeline config generator, metric view
else, as the whole answer or under     generator, deployer, validator (whole
a name                                 answer, or one view's entry)
the whole answer ``{"error": "<text>",  Genie space generator (``detail``,
...}`` whose other keys only explain   ``payload_sent``), Genie space sync and
the failure (``detail``, ``details``,  the tools answering ``success: false``
``message``, ``hint``,
``payload_sent``, ``http_status``,
``status_code``) or say it failed
(``success`` / ``ok`` false)
an entry of ``deployment_results``     deployer, per view: the statement failed,
or ``results`` whose ``status`` is     the deployed view exposes none of its
``error``, ``failed``, ``fail``,       measures, or its grants were not put back
``deployed_incomplete`` or
``deployed_grants_incomplete``
``deployment_results`` with entries,   deployer: every view was skipped (its
none of them ``validated`` or          definition is empty or its source is
``deployed*``                          still a TODO), so nothing was deployed
``zero_view_diagnosis`` filled and     metric view generator: nothing could be
no view in ``yaml`` (the catch-all     generated; the diagnosis says why
``none_allocated_measures`` is not
a view)
=====================================  =========================================

A verdict is not a failure: a validator's ``INVALID`` or ``REVIEW``, a
deployer check's ``failing`` or ``differs``, a single ``skipped`` view beside
deployed ones and the ``status: error`` lines of the config generator's
enrichment log (optional steps that did not apply) are results to read, and
leave the run successful.

**Where the answers are read.** A crew's result is its tool's answer. A flow's
result is the answer of its LAST crew only, so the answers of the tools that
ran before it are read from the run's trace: every finished tool call is a
trace event whose ``output.content`` is the tool's answer. When a tool was
called more than once in a task (a retry), its last answer is the one that
counts. An answer that the trace holds only in part cannot be read, and
``trace_tool_answers`` says so instead of passing over it.

A failure is only detectable when the tool's answer arrives as JSON. An agent
that paraphrases its tool's answer into prose leaves nothing to recognise. A
run that called no tool at all leaves no answer either; ``tool_calls`` reads
that from the trace (a warning, and a failure for a crew whose only task
answers with its tool's result).
"""

from __future__ import annotations

import json
from typing import Any, Mapping, Sequence

#: The generator's file of measures it could not place on any table. It sits in
#: the answer's ``yaml`` beside the views, and is not one.
CATCH_ALL_VIEW = "none_allocated_measures"

_FAILED_STATUSES = frozenset(
    {"error", "failed", "fail", "deployed_incomplete", "deployed_grants_incomplete"}
)
_DONE_STATUS = "validated"
_DONE_PREFIX = "deployed"
_PER_VIEW_RESULTS = ("deployment_results", "results")
_DEPLOYMENT_RESULTS = "deployment_results"
_MAX_JSON_DEPTH = 6
_TOOL_FINISHED = "tool_finished"


def as_json_object(text: str) -> dict[str, Any] | None:
    """The JSON object ``text`` is, or ``None`` when it is anything else."""
    stripped = text.strip()
    if not stripped.startswith("{"):
        return None
    try:
        parsed = json.loads(stripped)
    except ValueError:
        return None
    return parsed if isinstance(parsed, dict) else None


def unwrapped(result: Any) -> Any:
    """The result with its text wrapping removed.

    A tool's JSON answer reaches the run record as text, often inside an object
    with a single key (``{"content": "<json>"}``). The UI parses that before it
    looks at the shape; so does this.
    """
    for _ in range(_MAX_JSON_DEPTH):
        if isinstance(result, str):
            parsed = as_json_object(result)
            if parsed is None:
                return result
            result = parsed
        elif isinstance(result, dict) and len(result) == 1:
            only = next(iter(result.values()))
            parsed = as_json_object(only) if isinstance(only, str) else None
            if parsed is None:
                return result
            result = parsed
        else:
            return result
    return result


def real_views(definitions: Any) -> dict[str, Any]:
    """The metric views of a generator answer's ``yaml``, without the catch-all."""
    if not isinstance(definitions, Mapping):
        return {}
    return {
        str(name): content
        for name, content in definitions.items()
        if name != CATCH_ALL_VIEW
    }


def _only_error(value: Mapping[str, Any]) -> str | None:
    """The text of an answer that is ``{"error": "<text>"}`` and nothing else."""
    if set(value) != {"error"}:
        return None
    text = value["error"]
    return text.strip() if isinstance(text, str) and text.strip() else None


#: Keys an error answer carries besides ``error`` to explain the failure. An answer with any
#: other key is a result that mentions an error (a step's log, a check), not a failure.
_ERROR_DETAIL_KEYS = frozenset(
    {
        "detail",
        "details",
        "message",
        "hint",
        "payload_sent",
        "http_status",
        "status_code",
    }
)
#: Flags an error answer may carry; they must say the call failed.
_ERROR_FLAGS = ("success", "ok")


def _error_answer(value: Mapping[str, Any]) -> str | None:
    """The text of a whole answer that reports its failure with explanation beside it:
    ``{"error": "<text>", "detail": ..., "payload_sent": ...}``, ``{"success": false,
    "error": "<text>"}``. Only the whole answer is read this way, never a part of one.
    """
    text = value.get("error")
    if not isinstance(text, str) or not text.strip():
        return None
    if any(value.get(flag) for flag in _ERROR_FLAGS):
        return None
    if not set(value) - {"error", *_ERROR_FLAGS} <= _ERROR_DETAIL_KEYS:
        return None
    detail = value.get("detail") or value.get("details") or value.get("message")
    detail = str(detail).strip()[:300] if detail else ""
    hint = value.get("hint")
    message = text.strip()
    if isinstance(hint, str) and hint.strip():
        message += f" ({hint.strip()})"
    return f"{message}: {detail}" if detail else message


def _status(entry: Any) -> str:
    return str(entry.get("status") or "").lower() if isinstance(entry, Mapping) else ""


def _view_failures(results: Mapping[str, Any]) -> list[str]:
    failures = []
    for view, entry in results.items():
        status = _status(entry)
        if status in _FAILED_STATUSES:
            detail = entry.get("message") or entry.get("error") or status
            failures.append(f"{view}: {detail}")
    return failures


def _nothing_deployed(results: Mapping[str, Any]) -> str | None:
    """A deploy in which no view was validated or deployed, and none failed either."""
    statuses = [_status(entry) for entry in results.values()]
    statuses = [status for status in statuses if status]
    if not statuses or any(
        status == _DONE_STATUS
        or status.startswith(_DONE_PREFIX)
        or status in _FAILED_STATUSES
        for status in statuses
    ):
        return None
    reasons = list(
        dict.fromkeys(
            str(entry.get("message")).strip()
            for entry in results.values()
            if isinstance(entry, Mapping) and entry.get("message")
        )
    )
    detail = f" ({'; '.join(reasons)})" if reasons else ""
    return f"no view was deployed: all {len(statuses)} were skipped{detail}"


def _no_views(value: Mapping[str, Any]) -> str | None:
    diagnosis = value.get("zero_view_diagnosis")
    if not isinstance(diagnosis, Mapping) or not diagnosis:
        return None
    if real_views(value.get("yaml")):
        return None
    parts = [
        str(diagnosis[name]).strip()
        for name in ("reason", "recommended_action")
        if diagnosis.get(name)
    ]
    return "no metric view was generated" + (": " + " ".join(parts) if parts else "")


def _collect(value: Any, name: str, depth: int, found: list[str]) -> None:
    if depth > _MAX_JSON_DEPTH:
        return
    if isinstance(value, str):
        parsed = as_json_object(value)
        if parsed is not None:
            _collect(parsed, name, depth + 1, found)
        return
    if isinstance(value, (list, tuple)):
        for item in value:
            _collect(item, name, depth + 1, found)
        return
    if not isinstance(value, Mapping):
        return
    whole = _only_error(value)
    if whole is not None:
        found.append(f"{name}: {whole}" if name else whole)
        return
    nothing = _no_views(value)
    if nothing is not None:
        found.append(nothing)
    for key, item in value.items():
        if key in _PER_VIEW_RESULTS and isinstance(item, Mapping):
            found.extend(_view_failures(item))
            # an entry can also be a bare {"error": ...} (the validator's per-view form)
            for view, entry in item.items():
                if isinstance(entry, Mapping) and _only_error(entry) is not None:
                    found.append(f"{view}: {_only_error(entry)}")
            if key == _DEPLOYMENT_RESULTS:
                skipped = _nothing_deployed(item)
                if skipped is not None:
                    found.append(skipped)
        elif key not in ("yaml", "sql"):  # definitions are text to deploy, not answers
            _collect(item, str(key), depth + 1, found)


def tool_errors(result: Any) -> list[str]:
    """The failures a run's tools reported in ``result`` (a run record's result).

    See the module docstring for the answers that count. The messages are the
    tools' own text and can quote a request; scrub them before showing them.
    """
    found: list[str] = []
    answer = unwrapped(result)
    whole = _error_answer(answer) if isinstance(answer, Mapping) else None
    if whole is not None:
        return [whole]
    _collect(answer, "", 0, found)
    return list(dict.fromkeys(found))


def _trace_field(trace: Mapping[str, Any], name: str) -> Any:
    """A field the trace row carries in its metadata, its output or the output's extras."""
    output = trace.get("output")
    output = output if isinstance(output, Mapping) else {}
    extra = output.get("extra_data")
    for holder in (trace.get("trace_metadata"), extra, output):
        if isinstance(holder, Mapping) and holder.get(name) is not None:
            return holder[name]
    return None


def _is_finished_tool_call(trace: Mapping[str, Any]) -> bool:
    if not str(trace.get("event_type") or "").startswith("tool"):
        return False
    operation = _trace_field(trace, "operation")
    return operation is None or operation == _TOOL_FINISHED


def trace_tool_answers(
    traces: Sequence[Mapping[str, Any]],
) -> tuple[list[dict[str, Any]], list[str]]:
    """The tools' answers a run's trace holds, and the tools whose answer is cut short.

    One answer per tool and task: the last, so a call that failed and was
    repeated with success does not count against the run. Only answers that
    are JSON objects are returned; a tool that answers in prose has none.

    Returns:
        ``(answers, unreadable)``. ``unreadable`` names each tool whose last
        answer starts as JSON and does not parse, which is what a trace row
        looks like when it kept only the beginning of a long answer.
    """
    last: dict[tuple[str, str], str] = {}
    for trace in traces:
        if not _is_finished_tool_call(trace):
            continue
        output = trace.get("output")
        content = output.get("content") if isinstance(output, Mapping) else output
        if not isinstance(content, str) or not content.strip():
            continue
        tool = str(_trace_field(trace, "tool_name") or trace.get("event_context") or "")
        task = str(_trace_field(trace, "task_id") or "")
        last[(tool, task)] = content
    answers: list[dict[str, Any]] = []
    unreadable: list[str] = []
    for (tool, _task), content in last.items():
        parsed = as_json_object(content)
        if parsed is not None:
            answers.append(parsed)
        elif content.lstrip().startswith("{"):
            unreadable.append(tool or "a tool")
    return answers, list(dict.fromkeys(unreadable))
