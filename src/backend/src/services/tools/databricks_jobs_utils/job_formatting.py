"""Readable text for Jobs API objects: job lists, job details and recent runs.

Each function returns text and never calls the API, so the tool keeps its own
error handling around them.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from src.services.tools.databricks_jobs_utils.fields import (
    as_object,
    as_objects,
)
from src.services.tools.databricks_jobs_utils.timestamps import (
    MINUTES,
    SECONDS,
    format_epoch_ms,
)

Job = Mapping[str, object]

#: Task kinds, in the order their keys are checked. The first key present wins.
_TASK_KINDS = (
    ("notebook_task", "Notebook"),
    ("python_task", "Python"),
    ("sql_task", "SQL"),
    ("spark_jar_task", "Spark JAR"),
    ("pipeline_task", "Pipeline"),
    ("dbt_task", "dbt"),
)

#: The target shown beside a task key: (task key, template, field of the task).
_TASK_TARGETS = (
    ("notebook_task", "Notebook: {}", "notebook_path"),
    ("python_task", "Python: {}", "python_file"),
    ("sql_task", "SQL: warehouse {}", "warehouse_id"),
    ("spark_jar_task", "Spark JAR: {}", "main_class_name"),
    ("pipeline_task", "Pipeline: {}", "pipeline_id"),
)


def _task_kind(task: Job) -> str:
    for key, label in _TASK_KINDS:
        if key in task:
            return label
    return "Other"


def _task_target(task: Job) -> str:
    for key, template, field in _TASK_TARGETS:
        if key in task:
            return f" ({template.format(as_object(task[key]).get(field, 'Unknown'))})"
    return " (dbt)" if "dbt_task" in task else ""


def _task_summary(settings: Job) -> str:
    tasks = as_objects(settings.get("tasks"))
    summary = f"{len(tasks)} task(s)"
    if tasks:
        kinds = {_task_kind(task) for task in tasks}
        summary += f" ({', '.join(sorted(kinds))})"
    return summary


def _format_list_entry(job: Job, include_creator: bool) -> str:
    settings = as_object(job.get("settings"))
    name = settings.get("name", "Unnamed Job")
    creator = job.get("creator_user_name", "Unknown")
    created = format_epoch_ms(job.get("created_time"), MINUTES) or "Unknown"
    output = f"🔧 {name}\n"
    if include_creator:
        output += (
            f"   ID: {job.get('job_id')} | Creator: {creator} | Created: {created}\n"
        )
    else:
        output += f"   ID: {job.get('job_id')} | Created: {created}\n"
    output += f"   Tasks: {_task_summary(settings)}\n"
    if "schedule" in settings:
        cron = as_object(settings["schedule"]).get("quartz_cron_expression", "Unknown")
        output += f"   Schedule: {cron}\n"
    return output + "\n"


def format_job_list(jobs: Sequence[Job], include_creator: bool = True) -> str:
    """One entry per job: name, ID, creator (optional), creation time, tasks, schedule."""
    return "".join(_format_list_entry(job, include_creator) for job in jobs)


def _tasks_block(settings: Job) -> str:
    tasks = as_objects(settings.get("tasks"))
    if not tasks:
        return ""
    output = "Tasks:\n"
    for index, task in enumerate(tasks):
        task_key = task.get("task_key", f"Task_{index}")
        output += f"  - {task_key}{_task_target(task)}\n"
    return output + "\n"


def _clusters_block(settings: Job) -> str:
    clusters = as_objects(settings.get("job_clusters"))
    if not clusters:
        return ""
    output = "Clusters:\n"
    for cluster in clusters:
        output += f"  - {cluster.get('job_cluster_key', 'Unknown')}: "
        new_cluster = as_object(cluster.get("new_cluster"))
        if new_cluster:
            nodes = new_cluster.get("node_type_id", "Unknown")
            workers = new_cluster.get("num_workers", "Unknown")
            output += f"{nodes} ({workers} workers)"
        output += "\n"
    return output + "\n"


def _schedule_block(settings: Job) -> str:
    if not settings.get("schedule"):
        return ""
    schedule = as_object(settings.get("schedule"))
    cron = schedule.get("quartz_cron_expression", "Unknown")
    timezone = schedule.get("timezone_id", "UTC")
    return f"Schedule: {cron} ({timezone})\n\n"


def format_job_details(response: Job) -> str:
    """A job's full description, up to (not including) its recent runs."""
    settings = as_object(response.get("settings"))
    name = settings.get("name", "Unnamed Job")
    created = format_epoch_ms(response.get("created_time"), SECONDS) or "Unknown"
    output = "Job Details:\n" + "=" * 80 + "\n"
    output += f"🔧 {name}\n"
    output += f"   Job ID: {response.get('job_id')}\n"
    output += f"   Creator: {response.get('creator_user_name', 'Unknown')}\n"
    output += f"   Created: {created}\n\n"
    output += _tasks_block(settings)
    output += _clusters_block(settings)
    output += _schedule_block(settings)
    return output


def _run_emoji(result: object) -> str:
    if result == "SUCCESS":
        return "🟢"
    return "🔴" if result == "FAILED" else "🟡"


def format_recent_runs(runs: Sequence[Job]) -> str:
    """The ``Recent Runs`` section: one line per run, newest first as listed."""
    output = "Recent Runs:\n"
    for run in runs:
        state = as_object(run.get("state"))
        status = as_object(run.get("status"))
        life_cycle = state.get("life_cycle_state") or status.get("state", "Unknown")
        termination = as_object(status.get("termination_details"))
        result = state.get("result_state") or termination.get("type", "")
        started = format_epoch_ms(run.get("start_time"), MINUTES) or "Unknown"
        output += f"  {_run_emoji(result)} Run {run.get('run_id')}: {life_cycle}"
        if result:
            output += f" ({result})"
        output += f" - {started}\n"
    return output
