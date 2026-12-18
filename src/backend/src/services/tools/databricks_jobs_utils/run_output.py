"""Fetching a job run's output, one task run at a time.

``runs/get-output`` answers for a single TASK run. Asked for the parent run of a
multi-task job it returns 400 ("Retrieving the output of runs with multiple
tasks is not supported"), so the parent is read with ``runs/get`` first and the
output fetched for each of its task runs.
"""

from __future__ import annotations

from src.services.tools.databricks_jobs_utils.listing import JobsApiCall

RUNS_GET_ENDPOINT = "/api/2.2/jobs/runs/get"
RUNS_GET_OUTPUT_ENDPOINT = "/api/2.2/jobs/runs/get-output"


async def fetch_run_outputs(
    call: JobsApiCall, run_id: int
) -> list[tuple[str, int, dict[str, object] | str]]:
    """``(task_key, task_run_id, output-or-error)`` for every task of the run.

    A run with no task runs listed is fetched as itself (``task_key`` empty).
    One failing task is reported in its slot and does not hide the others.
    """
    run = await call("GET", RUNS_GET_ENDPOINT, params={"run_id": run_id})
    tasks = run.get("tasks")
    task_runs = [
        (str(task.get("task_key") or ""), task["run_id"])
        for task in (tasks if isinstance(tasks, list) else [])
        if isinstance(task, dict) and isinstance(task.get("run_id"), int)
    ]
    if not task_runs:
        output = await call("GET", RUNS_GET_OUTPUT_ENDPOINT, params={"run_id": run_id})
        return [("", run_id, output)]
    results: list[tuple[str, int, dict[str, object] | str]] = []
    for task_key, task_run_id in task_runs:
        try:
            output = await call(
                "GET", RUNS_GET_OUTPUT_ENDPOINT, params={"run_id": task_run_id}
            )
        # _make_api_call raises a bare Exception for any HTTP failure.
        except Exception as exc:  # noqa: BLE001 — reported in this task's slot
            results.append((task_key, task_run_id, str(exc)))
            continue
        results.append((task_key, task_run_id, output))
    return results
