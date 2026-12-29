"""Single execution control: how often each action may run, and never the same
run twice.

An agent can loop, and a looping agent triggers the same job again and again.
So every action has a usage limit (``run`` defaults to one) and a run of a job
with parameters it already ran with is refused while that run is tracked. The
run tracking is process-wide; the usage counts belong to the tool instance.
The text of each refusal is in ``tracking``.
"""

from __future__ import annotations

import hashlib
import json
import re
from typing import TYPE_CHECKING, Dict, Optional

from src.services.tools.databricks_jobs_utils.log import logger
from src.services.tools.databricks_jobs_utils.tracking import (
    duplicate_run_text,
    limit_reached_text,
    reset_report,
    tracked_run_note,
)

#: Run identity (job and parameters) -> the run id it started. Module-level so
#: Pydantic does not take it for a field of the tool.
_GLOBAL_RUN_EXECUTIONS: Dict[str, str] = {}


def deterministic_hash(data: object) -> str:
    """A hash of ``data`` that is the same in every process and instance."""
    # JSON with sorted keys for a consistent ordering; SHA256 for a stable digest
    json_str = json.dumps(data, sort_keys=True, default=str)
    return hashlib.sha256(json_str.encode()).hexdigest()[:16]


def run_execution_key(job_id: object, job_params: object) -> str:
    """Identity of a run request: the job and its parameters."""
    param_hash = deterministic_hash(job_params) if job_params else "no_params"
    return f"run_{job_id}_{param_hash}"


class JobsRunControlMixin:
    """The usage limits and duplicate-run guard of ``DatabricksJobsTool``."""

    if TYPE_CHECKING:
        # Declared on the tool (a Pydantic field and private attributes).
        current_usage_count: int
        _action_limits: Dict[str, Optional[int]]
        _action_usage_counts: Dict[str, int]

    @classmethod
    def clear_execution_tracking(cls) -> None:
        """Clear all execution tracking (mainly for testing)."""
        _GLOBAL_RUN_EXECUTIONS.clear()
        logger.info("[SINGLE_EXECUTION] Cleared all execution tracking")

    @classmethod
    def get_execution_stats(cls) -> Dict[str, int]:
        """Get execution tracking statistics."""
        return {"tracked_runs": len(_GLOBAL_RUN_EXECUTIONS)}

    def reset_execution_state(self) -> str:
        """Clear run tracking and action counts so runs can happen again."""
        previous_runs = len(_GLOBAL_RUN_EXECUTIONS)
        previous_counts = self._action_usage_counts.copy()

        self.current_usage_count = 0
        _GLOBAL_RUN_EXECUTIONS.clear()
        self._action_usage_counts = {action: 0 for action in self._action_limits}

        logger.info(
            "[RESET_EXECUTION_STATE] Cleared %d run executions, reset all usage counts",
            previous_runs,
        )
        return reset_report(previous_runs, previous_counts, self._action_limits)

    def _limit_reached_message(self, action: str, action_limit: int) -> str:
        logger.warning(
            "[ACTION_LIMIT] Action '%s' has reached its limit of %d executions",
            action,
            action_limit,
        )
        return limit_reached_text(
            action, action_limit, self._action_usage_counts, self._action_limits
        )

    def _duplicate_run_message(
        self, job_id: object, job_params: object
    ) -> Optional[str]:
        """The refusal for a run of the same job with the same parameters, if one ran."""
        execution_key = run_execution_key(job_id, job_params)
        if execution_key not in _GLOBAL_RUN_EXECUTIONS:
            return None
        previous_run_id = _GLOBAL_RUN_EXECUTIONS[execution_key]
        tracked_runs = self.get_execution_stats()["tracked_runs"]
        logger.warning(
            "[DUPLICATE_PREVENTION] Preventing duplicate run of job %s - already "
            "executed with run_id: %s. Total tracked runs: %d",
            job_id,
            previous_run_id,
            tracked_runs,
        )
        return duplicate_run_text(job_id, previous_run_id, tracked_runs)

    def _precheck(
        self, action: str, job_id: object, job_params: object
    ) -> Optional[str]:
        """The message that stops ``action`` before it runs (its limit, or a repeat run)."""
        action_limit = self._action_limits.get(action)
        action_usage = self._action_usage_counts.get(action, 0)
        if action_limit is not None and action_usage >= action_limit:
            return self._limit_reached_message(action, action_limit)
        if action == "run":
            return self._duplicate_run_message(job_id, job_params)
        return None

    def _track_triggered_run(
        self, job_id: object, job_params: object, result: str
    ) -> str:
        """Record a successful trigger so the same run cannot be repeated."""
        if not (result and "Successfully triggered job" in result):
            return result
        run_id_match = re.search(r"Run ID: (\d+)", result)
        if not run_id_match:
            return result
        new_run_id = run_id_match.group(1)
        _GLOBAL_RUN_EXECUTIONS[run_execution_key(job_id, job_params)] = new_run_id
        self.current_usage_count += 1
        self._action_usage_counts["run"] += 1
        usage = self._action_usage_counts["run"]
        logger.info(
            "[SINGLE_EXECUTION] Tracked successful run: job_id=%s, run_id=%s, "
            "action_usage=%d, total_tracked_runs=%d",
            job_id,
            new_run_id,
            usage,
            len(_GLOBAL_RUN_EXECUTIONS),
        )
        return result + tracked_run_note(usage, self._action_limits.get("run"))
