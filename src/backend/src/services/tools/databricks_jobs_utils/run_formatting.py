"""Readable text for job runs: status, monitoring hints, output and trigger results."""

from __future__ import annotations

import json
from collections.abc import Mapping

from src.services.tools.databricks_jobs_utils.fields import (
    as_list,
    as_object,
    as_objects,
)
from src.services.tools.databricks_jobs_utils.timestamps import (
    SECONDS,
    as_epoch_ms,
    format_epoch_ms,
)

Run = Mapping[str, object]

_ACTIVE_STATES = ("RUNNING", "PENDING")


def _start_text(start_ms: object) -> str:
    if not start_ms:
        return "Not started"
    return format_epoch_ms(start_ms, SECONDS) or "Unknown"


def _end_and_duration(start_ms: object, end_ms: object) -> tuple[str, str]:
    if not end_ms:
        return "Running", "In progress"
    end_text = format_epoch_ms(end_ms, SECONDS)
    if end_text is None:
        return "Unknown", "Unknown"
    if not start_ms:
        return end_text, "In progress"
    duration_ms = as_epoch_ms(end_ms) - as_epoch_ms(start_ms)
    return end_text, f"{duration_ms / 1000:.1f}s"


def _run_emoji(life_cycle: object, result: object) -> str:
    if result == "SUCCESS":
        return "✅"
    if result == "FAILED":
        return "❌"
    if result == "CANCELED":
        return "🚫"
    return "🔄" if life_cycle in _ACTIVE_STATES else "🟡"


def _task_emoji(result: object) -> str:
    if result == "SUCCESS":
        return "✅"
    if result == "FAILED":
        return "❌"
    return "🚫" if result == "CANCELED" else "🔄"


def _tasks_block(tasks: object) -> str:
    task_list = as_objects(tasks)
    if not task_list:
        return ""
    output = f"\nTasks ({len(task_list)}):\n"
    for task in task_list:
        task_state = as_object(task.get("state"))
        result = task_state.get("result_state", "")
        output += (
            f"  {_task_emoji(result)} {task.get('task_key', 'Unknown')}: "
            f"{task_state.get('life_cycle_state', 'Unknown')}"
        )
        if result:
            output += f" ({result})"
        output += "\n"
    return output


def format_run_status(response: Run) -> str:
    """A run's status, its times and its tasks (the monitoring hint is separate)."""
    state = as_object(response.get("state"))
    life_cycle = state.get("life_cycle_state", "Unknown")
    result = state.get("result_state", "")
    message = state.get("state_message", "")
    start_ms = response.get("start_time")
    end_text, duration = _end_and_duration(start_ms, response.get("end_time"))
    run_id = response.get("run_id")
    output = f"Run Status for {run_id}:\n" + "=" * 80 + "\n"
    output += f"{_run_emoji(life_cycle, result)} Job ID: {response.get('job_id')}\n"
    output += f"Run ID: {run_id}\n"
    output += f"Status: {life_cycle}"
    if result:
        output += f" ({result})"
    output += "\n"
    if message:
        output += f"Message: {message}\n"
    output += f"Started: {_start_text(start_ms)}\n"
    output += f"Ended: {end_text}\n"
    output += f"Duration: {duration}\n"
    return output + _tasks_block(response.get("tasks"))


def run_status_hint(response: Run) -> str:
    """What to do next for a run in its current state, or nothing."""
    state = as_object(response.get("state"))
    life_cycle = state.get("life_cycle_state", "Unknown")
    result = state.get("result_state", "")
    run_id = response.get("run_id")
    if life_cycle in _ACTIVE_STATES:
        return f"\n💡 Job is still running. Check again with: action='monitor', run_id={run_id}"
    if result == "FAILED":
        return (
            f"\n💡 Job failed. Get output with: action='get_output', run_id={run_id}"
            f"\n💡 Check logs in Databricks UI for job {response.get('job_id')}, run {run_id}"
        )
    if result == "SUCCESS":
        return f"\n💡 Get results with: action='get_output', run_id={run_id}"
    return ""


def _notebook_section(notebook_output: object) -> str:
    if not notebook_output:
        return ""
    notebook = as_object(notebook_output)
    result = notebook.get("result", "")
    output = "\n📔 Notebook Output:\n"
    output += f"   Result: {result}\n" if result else "   Result: (empty)\n"
    if notebook.get("truncated", False):
        output += "   ⚠️ Output was truncated\n"
    return output


def _error_section(error: object, error_trace: object) -> str:
    output = ""
    if error:
        output += f"\n❌ Error: {error}\n"
    if error_trace:
        trace = str(error_trace)
        output += f"\n📋 Error Trace:\n{trace[:2000]}\n"
        if len(trace) > 2000:
            output += f"   ... (truncated, full trace is {len(trace)} chars)\n"
    return output


def _sql_section(sql_output: object) -> str:
    if not sql_output:
        return ""
    sql = as_object(sql_output)
    output = "\n📊 SQL Output:\n"
    if "query_output" in sql:
        query = as_object(sql["query_output"])
        output += f"   Query: {query.get('query_text', 'N/A')}\n"
        output += f"   Warehouse: {query.get('warehouse_id', 'N/A')}\n"
        if query.get("output_link"):
            output += f"   Output Link: {query['output_link']}\n"
    if "dashboard_output" in sql:
        dashboard = as_object(sql["dashboard_output"])
        output += f"   Dashboard Widgets: {len(as_list(dashboard.get('widgets')))}\n"
    if "alert_output" in sql:
        alert = as_object(sql["alert_output"])
        output += f"   Alert State: {alert.get('alert_state', 'N/A')}\n"
    return output


def _run_job_section(run_job_output: object) -> str:
    if not run_job_output:
        return ""
    triggered = as_object(run_job_output).get("run_id", "N/A")
    return f"\n🔗 Run Job Output:\n   Triggered Run ID: {triggered}\n"


def _metadata_section(metadata: object) -> str:
    state = as_object(as_object(metadata).get("state"))
    if not state:
        return ""
    output = f"\nRun State: {state.get('life_cycle_state', 'Unknown')}"
    if state.get("result_state"):
        output += f" ({state['result_state']})"
    output += "\n"
    if state.get("state_message"):
        output += f"Message: {state['state_message']}\n"
    return output


def format_run_output(response: Run) -> str:
    """One task run's ``runs/get-output`` body as readable text."""
    notebook_output = response.get("notebook_output")
    error = response.get("error")
    sql_output = response.get("sql_output")
    run_job_output = response.get("run_job_output")
    output = _notebook_section(notebook_output)
    output += _error_section(error, response.get("error_trace"))
    output += _sql_section(sql_output)
    output += _run_job_section(run_job_output)
    output += _metadata_section(response.get("metadata"))
    if not (notebook_output or error or sql_output or run_job_output):
        output += "\nNo output data available for this run.\n"
        output += "The run may still be in progress or may not produce output.\n"
    return output


def format_trigger(
    job_id: object, run_id: object, status: str, job_params: object, started: str
) -> str:
    """The reply to a successful ``run``: the run ID, the parameters and next steps."""
    output = f"✅ Successfully triggered job {job_id}\n\n"
    output += f"Run ID: {run_id}\n"
    output += f"Status: {status}\n"
    if job_params:
        output += f"\nParameters passed:\n{json.dumps(job_params, indent=2)}\n"
    output += f"\n🚀 Job run {started}"
    output += f"\n💡 Monitor progress with: action='monitor', run_id={run_id}"
    return output
