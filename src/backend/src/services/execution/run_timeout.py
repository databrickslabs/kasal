"""Wall-clock limits for a crew or flow run.

Two limits apply to a run:

* the whole run, enforced by the parent process (``run_deadline`` in the
  crew and flow ``process_executor`` modules), counted from process start;
* for a flow, the kickoff of each crew inside it, enforced in the child
  (``flow_methods``), which must never be shorter than the run itself.

A run states its own whole-run limit as ``run_timeout_seconds``; without one
the server default ``KASAL_CREW_RUN_TIMEOUT_SECONDS`` applies. The value is
read by the parent when it starts the subprocess and, for a flow, carried into
the child by ``subprocess_bootstrap.adopt_payload``. Each run has its own
child process, so the child-side value is process-scoped on purpose.
"""

from typing import Mapping, Optional

from src.config.settings import settings
from src.schemas.run_timeout import MAX_RUN_TIMEOUT_SECONDS

#: Per-crew kickoff timeout inside a flow run, before any per-run raise.
CREW_KICKOFF_TIMEOUT_SECONDS = float(settings.KASAL_FLOW_CREW_TIMEOUT_SECONDS)

#: The whole-run value this interpreter was started with, if it is a flow child.
_child_run_timeout: Optional[float] = None


def _checked_seconds(value: object) -> float:
    """``value`` as a positive whole number of seconds within the cap."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"run_timeout_seconds must be a whole number, got {value!r}")
    if not 0 < value <= MAX_RUN_TIMEOUT_SECONDS:
        raise ValueError(
            f"run_timeout_seconds must be between 1 and {MAX_RUN_TIMEOUT_SECONDS}, "
            f"got {value}"
        )
    return float(value)


def resolve_run_timeout(run_timeout_seconds: Optional[object] = None) -> float:
    """The whole-run limit for a run: its own value, else the server default."""
    if run_timeout_seconds is None:
        return float(settings.KASAL_CREW_RUN_TIMEOUT_SECONDS)
    return _checked_seconds(run_timeout_seconds)


def adopt_run_timeout(payload: Optional[Mapping[str, object]]) -> None:
    """Record the run's own limit in a spawned flow child (no-op when absent)."""
    global _child_run_timeout
    value = payload.get("run_timeout_seconds") if payload else None
    _child_run_timeout = None if value is None else _checked_seconds(value)


def flow_crew_kickoff_timeout(base: float = CREW_KICKOFF_TIMEOUT_SECONDS) -> float:
    """The timeout for one crew kickoff in this flow child.

    A crew cannot legitimately run longer than the run that contains it, so a
    run with its own limit raises the per-crew kickoff to that limit. Without
    one the base value is returned unchanged.
    """
    if _child_run_timeout is None:
        return base
    return max(base, _child_run_timeout)
