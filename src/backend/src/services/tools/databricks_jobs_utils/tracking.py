"""Text for the single-execution guard: limits, repeated runs and resets."""

from __future__ import annotations

from collections.abc import Mapping


def _slash_limit(limit: int | None) -> str:
    return f"/{limit}" if limit is not None else "/unlimited"


def usage_summary(counts: Mapping[str, int], limits: Mapping[str, int | None]) -> str:
    """Each action's usage against its limit."""
    text = "Current action usage:\n"
    for action, count in counts.items():
        text += f"- {action}: {count}{_slash_limit(limits.get(action))}\n"
    return text


def limit_reached_text(
    action: str,
    action_limit: int,
    counts: Mapping[str, int],
    limits: Mapping[str, int | None],
) -> str:
    return (
        "⚠️ ACTION LIMIT REACHED\n\n"
        f"The '{action}' action has reached its usage limit of {action_limit}.\n"
        "🔒 This prevents accidental overuse of this action.\n\n"
        f"{usage_summary(counts, limits)}\n"
        "💡 Use reset_execution_state() or create a new tool instance to reset limits."
    )


def duplicate_run_text(job_id: object, previous_run_id: str, tracked_runs: int) -> str:
    return (
        "⚠️ DUPLICATE RUN PREVENTED\n\n"
        f"Job {job_id} with these parameters has already been executed.\n"
        f"Previous run_id: {previous_run_id}\n\n"
        "🔒 This tool enforces single execution to prevent duplicate job runs.\n"
        f"💡 Use action='monitor', run_id={previous_run_id} to check the status of the existing run.\n\n"
        f"📊 Global tracking stats: {tracked_runs} runs"
    )


def tracked_run_note(usage: int, action_limit: int | None) -> str:
    """Appended to a successful run: the duplicate guard and the usage so far."""
    limit_text = f"{action_limit}" if action_limit is not None else "unlimited"
    return (
        "\n\n🔒 EXECUTION TRACKING: This tool will prevent duplicate runs of this job with these parameters."
        f"\n📊 Action Usage: run {usage}/{limit_text}"
    )


def reset_report(
    previous_runs: int,
    previous_counts: Mapping[str, int],
    limits: Mapping[str, int | None],
) -> str:
    output = "🔄 EXECUTION STATE RESET\n\nCleared tracking for:\n"
    output += f"- {previous_runs} previous job runs\n"
    output += f"- Total: {previous_runs} executions\n\n"
    output += "Action usage counts reset:\n"
    for action, count in previous_counts.items():
        limit_str = _slash_limit(limits.get(action))
        output += f"- {action}: {count}{limit_str} → 0{limit_str}\n"
    output += (
        "\n⚠️ Single execution protection is now reset - the tool can run jobs again."
    )
    return output
