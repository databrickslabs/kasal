"""Pure helpers for the MLflow trace link and a run's evaluation row.

``MLflowService`` does the I/O (auth, configuration, the execution record);
these turn what it read into the link the UI opens and the texts the judges
score.
"""

from __future__ import annotations

import json
from typing import Dict, Optional, Tuple
from urllib.parse import urlencode

from src.utils.auth_context import AuthContext

#: Input keys tried in order for a single text the relevance judges can read.
_INPUT_KEYS = ("question", "query", "prompt", "input", "task")
#: Result keys tried in order for the run's answer.
_RESULT_KEYS = ("content", "output", "result", "final_answer")
#: The longest JSON fallback a judge is handed.
_MAX_TEXT = 4000


def auth_workspace(auth: Optional[AuthContext]) -> Tuple[str, Optional[str]]:
    """The auth context's workspace URL, and the workspace id its host starts with
    (``https://<id>.cloud.databricks.com``); ``("", None)`` without a URL."""
    if not (auth and auth.workspace_url):
        return "", None
    url = auth.workspace_url.rstrip("/")
    if ".databricks.com" not in url:
        return url, None
    return url, url.replace("https://", "").split(".")[0]


def run_trace_id(execution: object) -> Optional[str]:
    """The run's MLflow trace id as text, or None when it has none."""
    trace_id = getattr(execution, "mlflow_trace_id", None)
    if isinstance(trace_id, (str, int)) and trace_id:
        return str(trace_id)
    return None


def trace_deeplink(
    workspace_url: str,
    workspace_id: Optional[str],
    experiment_id: str,
    trace_id: Optional[str],
) -> Dict[str, Optional[str]]:
    """The traces page of the experiment (or the experiments list), opened on
    the run's trace when it has one."""
    if not workspace_url:
        return {
            "url": None,
            "experiment_id": experiment_id,
            "trace_id": trace_id,
            "workspace_url": None,
            "workspace_id": workspace_id,
            "message": "Workspace URL not configured; please configure Databricks credentials",
        }
    base = f"{workspace_url}/ml/experiments"
    if experiment_id:
        base += f"/{experiment_id}/traces"
    params: Dict[str, str] = {}
    if workspace_id:
        params["o"] = workspace_id
    if trace_id:
        params["selectedEvaluationId"] = trace_id
    return {
        "url": base + ("?" + urlencode(params) if params else ""),
        "experiment_id": experiment_id,
        "trace_id": trace_id,
        "workspace_url": workspace_url,
        "workspace_id": workspace_id,
    }


def _json_text(value: object) -> str:
    """``value`` as compact JSON, cut to what a judge is handed."""
    return json.dumps(value, ensure_ascii=False)[:_MAX_TEXT]


def evaluation_input_text(inputs: object) -> str:
    """The run's input as one text: the first non-empty question-like field,
    else the inputs as JSON, else as ``str``."""
    if isinstance(inputs, dict):
        for key in _INPUT_KEYS:
            value = inputs.get(key)
            if isinstance(value, str) and value.strip():
                return value.strip()
    try:
        return _json_text(inputs)
    except (TypeError, ValueError, RecursionError):
        return str(inputs)[:_MAX_TEXT]


def evaluation_prediction_text(result: object) -> Optional[str]:
    """The run's answer as text: a text field of a dict result (else the dict as
    JSON), a string result as it is, or None."""
    if isinstance(result, str):
        return result
    if not isinstance(result, dict):
        return None
    for key in _RESULT_KEYS:
        value = result.get(key)
        if isinstance(value, str) and value.strip():
            return value
    try:
        return _json_text(result)
    except (TypeError, ValueError, RecursionError):
        return None
