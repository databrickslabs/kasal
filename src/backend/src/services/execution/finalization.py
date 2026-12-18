"""Persist an execution's outcome independently of whether its worker returned.

Pending outcomes belong to the parent process, not to a live worker. The periodic
cleanup sweep retries them before considering legacy trace-based recovery. This
queue survives transient database failures, but not a restart of this process.
"""

import asyncio
import logging
from collections.abc import Mapping
from dataclasses import dataclass, replace
from typing import Any, Dict, cast

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ExecutionOutcome:
    """A run's outcome. ``superseded`` means a status already stored (see
    ``PRESERVED_STATUSES``) won, so this outcome was not written and ``status``
    is the stored one instead."""

    status: str | None
    message: str | None = None
    result: Any = None
    persisted: bool = False
    superseded: bool = False


_pending: dict[str, ExecutionOutcome] = {}
_TERMINAL = frozenset({"COMPLETED", "FAILED", "CANCELLED", "STOPPED", "REJECTED"})


def pending_execution_ids() -> frozenset[str]:
    """Runs with known outcomes must never be guessed successful from traces."""
    return frozenset(_pending)


async def settled_status(execution_id: str) -> str | None:
    """The stored status when it is one a finalization must not replace, else None.

    Reads through ``ExecutionStatusService.get_status``; an unreadable row is
    reported as not settled, so the caller retries rather than guessing.
    """
    from src.services.execution.status import (
        PRESERVED_STATUSES,
        ExecutionStatusService,
    )

    try:
        record = await ExecutionStatusService.get_status(execution_id)
    except Exception:
        logger.exception("Could not read status of execution %s", execution_id)
        return None
    stored = str(getattr(record, "status", "") or "").upper()
    return stored if stored in PRESERVED_STATUSES else None


async def persist_execution_outcome(
    execution_id: str,
    outcome: ExecutionOutcome,
    *,
    max_attempts: int = 3,
    retry_delay: float = 0.5,
) -> ExecutionOutcome:
    """Retry only the status write, retaining the actual outcome on failure."""
    from src.services.execution.status import ExecutionStatusService

    if outcome.status is None or outcome.persisted:
        return outcome
    terminal = outcome.status.upper() in _TERMINAL
    if terminal:
        _pending[execution_id] = outcome
    for attempt in range(max_attempts):
        try:
            if await ExecutionStatusService.update_status(
                job_id=execution_id,
                status=outcome.status,
                message=outcome.message or "",
                result=outcome.result,
                **cast(Dict[str, Any], {"preserve_terminal": True} if terminal else {}),
            ):
                if _pending.get(execution_id) is outcome:
                    del _pending[execution_id]
                return replace(outcome, persisted=True)
            # Not written. If a settled status already holds the row, this write
            # has been superseded on purpose; that is not a failure to retry.
            settled = await settled_status(execution_id)
            if settled and settled != outcome.status.upper():
                if _pending.get(execution_id) is outcome:
                    del _pending[execution_id]
                logger.info(
                    "Execution %s already settled at %s; %s not written",
                    execution_id,
                    settled,
                    outcome.status,
                )
                return replace(outcome, status=settled, persisted=True, superseded=True)
        except Exception:
            logger.exception("Status persistence failed for execution %s", execution_id)
        if attempt + 1 < max_attempts:
            await asyncio.sleep(retry_delay * 2**attempt)
    logger.error(
        "Execution %s status %s is not persisted (terminal recovery queued: %s)",
        execution_id,
        outcome.status,
        terminal,
    )
    return outcome


async def retry_pending_outcomes() -> int:
    """Called by the existing cleanup sweep; no workload is launched again."""
    recovered = 0
    for execution_id, outcome in list(_pending.items()):
        result = await persist_execution_outcome(execution_id, outcome, max_attempts=1)
        recovered += int(result.persisted)
    return recovered


async def log_failed_result(
    execution_id: str, result: Mapping[str, object], log: logging.Logger
) -> None:
    """Log a process result that says FAILED: at ERROR, unless the run is already COMPLETED.

    A crew announces COMPLETED ahead of its teardown. An app that stops right after (the
    SDK has seen COMPLETED) terminates the child during that teardown: its SIGTERM handler
    exits with code 1 before the result reaches the queue, and the parent reads "Process
    exited with code 1". The stored COMPLETED stands (``PRESERVED_STATUSES``), so that is
    no execution failure; it is logged as a warning with the exit code."""
    message = result.get("error", "Process execution failed")
    if await settled_status(execution_id) == "COMPLETED":
        log.warning(
            "Process for %s ended after the run was already COMPLETED (exit code %s: %s); "
            "the run stays COMPLETED",
            execution_id,
            result.get("exit_code", "unknown"),
            message,
        )
        return
    log.error("Process execution failed for %s: %s", execution_id, message)
    # The subprocess ships its full traceback in the result: without it a failure is a
    # bare one-line message with no frame information anywhere in the logs.
    if result.get("traceback"):
        log.error("Subprocess traceback for %s:\n%s", execution_id, result["traceback"])
