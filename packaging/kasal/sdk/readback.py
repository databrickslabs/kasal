"""What a finished run is read back as: its record, stored results and traces.

``runner`` reads a run once it has ended. A run's record, the conversion history
and the traces are each read on their own, and one that cannot be read is named
(the files written from the rest are then incomplete). ``why_not_done`` says why
a run that completed still counts as failed; ``log_hint`` names the log file of
a failed in-process run.
"""

from dataclasses import dataclass
from typing import Any, Mapping, Sequence

from kasal.sdk.artifacts import WrittenOutputs
from kasal.sdk.client import KasalClient
from kasal.sdk.definitions import Definition
from kasal.sdk.errors import KasalError
from kasal.sdk.settings import Settings
from kasal.sdk.tool_flags import degraded_reason
from kasal.sdk.transport import TransportError

__all__ = ["RunData", "log_hint", "read_run", "why_not_done"]


def why_not_done(written: WrittenOutputs) -> str:
    """Why a run that completed still counts as failed."""
    reasons: list[str] = []
    if written.tool_errors:
        more = len(written.tool_errors) - 1
        reasons.append(
            f"the run completed but a tool reported an error: {written.tool_errors[0]}"
            + (f" (and {more} more, see result.json)" if more else "")
        )
    if written.skipped:
        reasons.append(
            f"{len(written.skipped)} file(s) were not written because they "
            f"contain a credential: {', '.join(written.skipped)} — a tool echoed "
            "a value it was given; do not use the remaining files as a complete "
            "result"
        )
    if written.degraded:
        reasons.append(
            degraded_reason(written.degraded, written.tool_warnings, written.withheld)
        )
    return "; ".join(reasons)


@dataclass(frozen=True)
class RunData:
    """What was read back about a run, and what could not be."""

    record: Mapping[str, Any]
    history: Sequence[Mapping[str, Any]]
    traces: Sequence[Mapping[str, Any]]
    failure: str | None


async def read_run(
    client: KasalClient, execution_id: str, record: Mapping[str, Any]
) -> RunData:
    """The run's record, stored results and traces, each read on its own.

    One that cannot be read is named: the files written from the rest are then
    incomplete (no stored result means no ``pipeline_config.json`` and no
    metric views), and the run must not be reported as done.
    """
    history: list[dict[str, Any]] = []
    traces: list[dict[str, Any]] = []
    unread: list[str] = []
    if not record:
        try:
            record = await client.execution(execution_id)
        except (KasalError, TransportError) as failure:
            unread.append(f"the run's record ({failure})")
    try:
        history = await client.history(execution_id)
    except (KasalError, TransportError) as failure:
        unread.append(f"its stored results ({failure})")
    try:
        traces = await client.traces(execution_id)
    except (KasalError, TransportError) as failure:
        unread.append(f"its traces ({failure})")
    failure_text = (
        "could not read back "
        + ", ".join(unread)
        + " — the files written for this run are incomplete"
        if unread
        else None
    )
    return RunData(record, history, traces, failure_text)


def log_hint(settings: Settings, definition: Definition) -> str:
    """Where the cause of a failed in-process run is written.

    The run's own error is often only "Failed to prepare crew"; the reason (no
    credentials for the model, a tool that could not be built) is in the log
    the app writes for that kind of run.
    """
    if settings.server.url:
        return ""
    log = "flow.log" if definition.kind == "flow" else "crew.log"
    return f" (details: {settings.server.data_dir / 'logs' / log})"
