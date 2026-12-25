"""Evaluation records: shaping MLflow traces and trace rows into scorer input.

Pure helpers used by ``MLflowEvaluationRunner``. Nothing here talks to MLflow,
logs, or swallows errors: the runner owns the best-effort wrapping, so a
failure in one of these shapers surfaces to the caller that decides what to
do about it.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Dict, List, Optional

if TYPE_CHECKING:
    import pandas as pd

#: Keys a trace row or request/response JSON may carry its text under.
CONTEXT_KEYS: List[str] = [
    "contexts",
    "context",
    "retrieved_contexts",
    "docs",
    "documents",
]
ROW_MESSAGE_KEYS: List[str] = [
    "prompt",
    "question",
    "query",
    "input",
    "messages",
    "user_input",
    "task",
    "request",
]
ROW_PREDICTION_KEYS: List[str] = [
    "output",
    "response",
    "content",
    "answer",
    "final_answer",
    "text",
]
ROW_REFERENCE_KEYS: List[str] = [
    "reference",
    "ground_truth",
    "expected_answer",
    "label",
]
TRACE_QUERY_KEYS: List[str] = [
    "query",
    "question",
    "prompt",
    "messages",
    "input",
    "user_input",
    "task",
]
TRACE_PARAM_QUERY_KEYS: List[str] = ["query", "question", "prompt"]
TRACE_RESPONSE_KEYS: List[str] = [
    "response",
    "output",
    "answer",
    "final_answer",
    "content",
    "text",
]


def find_text(d: Dict[str, object], keys: List[str]) -> Optional[str]:
    """The first non-blank string among ``keys`` of ``d``."""
    for k in keys:
        v = d.get(k)
        if isinstance(v, str) and v.strip():
            return v
    return None


def find_list_or_str(d: Dict[str, object], keys: List[str]) -> Optional[List[str]]:
    """The first non-empty list (stringified) or non-blank string among ``keys``."""
    for k in keys:
        v = d.get(k)
        if isinstance(v, list) and v:
            return [str(x) for x in v]
        if isinstance(v, str) and v.strip():
            return [v]
    return None


def _as_text(value: object) -> object:
    """Structured values are stored as JSON text; anything else is left as is."""
    if isinstance(value, (dict, list)):
        try:
            return json.dumps(value, ensure_ascii=False)
        except (TypeError, ValueError, RecursionError):
            return str(value)
    return value


def pick_text(attrs: Dict[str, object], row: "pd.Series", keys: List[str]) -> object:
    """The first non-blank value among ``keys``, read from the span attributes
    first and then from the row's own columns; None when nothing matches."""
    for kk in keys:
        v = attrs.get(kk) if isinstance(attrs, dict) else None
        if v is None and kk in row:
            v = row[kk]
        v = _as_text(v)
        if isinstance(v, str) and v.strip():
            return v.strip()
    return None


def trace_row_record(row: "pd.Series") -> Optional[Dict[str, object]]:
    """One evaluation record from a trace row, or None for a row with no text."""
    attrs = row.get("attributes", {})
    if not isinstance(attrs, dict):
        attrs = {}
    msg = pick_text(attrs, row, ROW_MESSAGE_KEYS)
    pred = pick_text(attrs, row, ROW_PREDICTION_KEYS)
    ctx = pick_text(attrs, row, CONTEXT_KEYS)
    ref = pick_text(attrs, row, ROW_REFERENCE_KEYS)

    if msg is None and pred is None:
        return None

    rec: Dict[str, object] = {"messages": msg or "", "predictions": pred or ""}
    if isinstance(ctx, str) and ctx.strip():
        rec["contexts"] = ctx
    if isinstance(ref, str) and ref.strip():
        rec["references"] = ref
    return rec


def records_from_frame(eval_df: "pd.DataFrame") -> List[Dict[str, object]]:
    """Inputs/outputs/expectations records for the scorer, one per dataframe row."""
    columns = eval_df.columns
    return [_frame_row_record(r, columns) for _, r in eval_df.iterrows()]


def _frame_row_record(r: "pd.Series", columns: "pd.Index") -> Dict[str, object]:
    inp: Dict[str, object] = {}
    msg_val = r.get("messages", "")
    if msg_val:
        inp["query"] = msg_val
    ctx_val = r.get("contexts") if "contexts" in columns else None
    out: Dict[str, object] = {"response": r.get("predictions", "")}
    rec: Dict[str, object] = {"inputs": inp, "outputs": out}
    if isinstance(ctx_val, str) and ctx_val.strip():
        rec["contexts"] = [ctx_val]
    ref_val = r.get("references") if "references" in columns else None
    if isinstance(ref_val, str) and ref_val.strip():
        rec["expectations"] = {
            "expected_response": ref_val,
            "expected_facts": [ref_val],
        }
    return rec


def parse_json_object(raw: object) -> object:
    """The JSON value of a trace's request/response string; {} when it is blank
    or not JSON at all."""
    if isinstance(raw, str) and raw.strip():
        try:
            return json.loads(raw)
        except (ValueError, RecursionError):
            return {}
    return {}


def has_request_json(trace_obj: object) -> bool:
    """True when the trace carries a non-blank request JSON string."""
    data = getattr(trace_obj, "data", None)
    req = getattr(data, "request", None) if data is not None else None
    return isinstance(req, str) and bool(req.strip())


def _dict_or_empty(value: object) -> Dict[str, object]:
    return value if isinstance(value, dict) else {}


def enriched_record(trace_obj: object) -> Optional[Dict[str, object]]:
    """A record with query, response and contexts read from a trace's request and
    response JSON; None when the trace yields none of them.

    A request or response that parses to something other than an object raises
    AttributeError, which the caller treats as "no enrichment for this run".
    """
    data = getattr(trace_obj, "data", None)
    req_obj = parse_json_object(
        getattr(data, "request", None) if data is not None else None
    )
    resp_obj = parse_json_object(
        getattr(data, "response", None) if data is not None else None
    )
    if not isinstance(req_obj, dict) or not isinstance(resp_obj, dict):
        # A JSON value that is not an object cannot be read for fields: the whole
        # enrichment is abandoned rather than yielding a partial record.
        raise AttributeError("trace request or response JSON is not an object")
    inputs_obj = _dict_or_empty(req_obj.get("inputs", {}))
    params_obj = _dict_or_empty(req_obj.get("parameters", {}))

    contexts: List[str] = []
    for source in (req_obj, inputs_obj, params_obj):
        contexts.extend(find_list_or_str(source, CONTEXT_KEYS) or [])
    all_ctx = [c for c in contexts if c.strip()]

    query = (
        find_text(inputs_obj, TRACE_QUERY_KEYS)
        or find_text(req_obj, TRACE_QUERY_KEYS)
        or find_text(params_obj, TRACE_PARAM_QUERY_KEYS)
        or ""
    )
    response = find_text(resp_obj, TRACE_RESPONSE_KEYS) or ""

    if not (query or response or all_ctx):
        return None
    rec: Dict[str, object] = {
        "inputs": {"query": query},
        "outputs": {"response": response},
    }
    if all_ctx:
        rec["contexts"] = all_ctx
    return rec
