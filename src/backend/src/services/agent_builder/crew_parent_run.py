"""The parent half of one crew run: what the payload carries, and what came back.

``ProcessCrewExecutor._run_admitted`` spawns and supervises the child process.
These are the two decisions it makes about the run's data, kept apart so the
supervision reads on its own: the identity stamped into the payload before the
spawn, and the result read back once the child has exited. The child half is
``crew_child_run``.
"""

from __future__ import annotations

import logging
from collections.abc import Sequence
from multiprocessing.process import BaseProcess
from multiprocessing.queues import Queue

logger = logging.getLogger(__name__)

#: Exit codes of a run that was stopped: SIGTERM, SIGKILL, or ``None`` when a
#: stop's fallback reaped the process and the handle never saw the code.
STOPPED_EXIT_CODES = (-15, -9, None)


def stamp_run_identity(
    crew_config: object, group_context: object, execution_id: str
) -> None:
    """Write the run's tenant, user token and execution id into its payload.

    SECURITY: ``group_id`` is REQUIRED for multi-tenant isolation in the
    subprocess; the authentication chain (OBO → SPN → PAT) in
    ``databricks_auth.py`` reads ``user_token`` from here. ``execution_id``
    scopes short-term memory to this run, so it is written even without a
    group context.
    """
    if not group_context:
        logger.error(
            "[ProcessCrewExecutor] SECURITY: No group_context provided - multi-tenant isolation will fail"
        )
    elif isinstance(crew_config, dict):
        _stamp_group_context(crew_config, group_context, execution_id)
    else:
        logger.warning(
            "[ProcessCrewExecutor] Cannot add user_token/group_id to crew_config - not a dict"
        )

    if isinstance(crew_config, dict) and "execution_id" not in crew_config:
        crew_config["execution_id"] = execution_id
        logger.info(
            "[ProcessCrewExecutor] Added execution_id to crew_config (fallback): %s",
            execution_id,
        )


def _stamp_group_context(
    crew_config: dict[str, object], group_context: object, execution_id: str
) -> None:
    group_id = getattr(group_context, "primary_group_id", None)
    if group_id:
        crew_config["group_id"] = group_id
        logger.info("[ProcessCrewExecutor] Added group_id to crew_config: %s", group_id)
    else:
        logger.error(
            "[ProcessCrewExecutor] SECURITY: No group_id in group_context - multi-tenant isolation may fail"
        )

    # Optional: the OBO credential databricks_auth.py prefers.
    user_token = getattr(group_context, "access_token", None)
    if user_token:
        crew_config["user_token"] = user_token
        logger.info(
            "[ProcessCrewExecutor] Added user_token to crew_config for OBO authentication"
        )
    else:
        logger.info(
            "[ProcessCrewExecutor] No user_token - databricks_auth.py will use the SPN, or a PAT when no SPN is configured"
        )

    crew_config["execution_id"] = execution_id
    logger.info(
        "[ProcessCrewExecutor] Added execution_id to crew_config: %s", execution_id
    )


def run_result(
    process: BaseProcess,
    drained: Sequence[dict[str, object]],
    result_queue: Queue[dict[str, object]],
    execution_id: str,
) -> dict[str, object]:
    """The result of a run whose child has exited.

    A stopped child is STOPPED whatever it wrote. Otherwise the result the
    reader drained while the child ran wins, then one still in the queue;
    with none, the exit code decides between COMPLETED and FAILED.
    """
    if process.exitcode in STOPPED_EXIT_CODES:
        logger.info(
            "Process %s was terminated (exit code %s)", process.pid, process.exitcode
        )
        return {
            "status": "STOPPED",
            "execution_id": execution_id,
            "message": "Execution was stopped by user",
            "exit_code": process.exitcode,
        }
    if drained:
        return drained[0]
    if not result_queue.empty():
        result = result_queue.get_nowait()
        logger.info(
            "Process %s completed with result status: %s",
            process.pid,
            result.get("status", "UNKNOWN"),
        )
        return result
    if process.exitcode == 0:
        return {
            "status": "COMPLETED",
            "execution_id": execution_id,
            "message": "Process completed successfully",
        }
    logger.warning(
        "Process %s exited with error code %s", process.pid, process.exitcode
    )
    return {
        "status": "FAILED",
        "execution_id": execution_id,
        "error": f"Process exited with code {process.exitcode}",
        "exit_code": process.exitcode,
    }
