"""Per-model circuit breaker for intent detection.

The failure table is owned by the caller (``DispatcherService`` keeps it as
class-level state shared by every instance). These functions only read and write
the table they are handed, so the state stays where it has always been and the
rules live in one place.
"""

import logging
import time
from typing import Dict, TypedDict

logger = logging.getLogger(__name__)


class BreakerState(TypedDict):
    """Failure bookkeeping for one intent model."""

    count: int
    last_failure: float


def _fresh() -> BreakerState:
    return {"count": 0, "last_failure": 0}


def is_open(
    failures: Dict[str, BreakerState],
    model: str,
    threshold: int,
    reset_seconds: float,
) -> bool:
    """Return True if the circuit for ``model`` is open (should fail fast).

    Once the reset window has passed the failure count is cleared and the circuit
    closes again.
    """
    if model not in failures:
        return False
    info = failures[model]
    if info.get("count", 0) >= threshold:
        if time.time() - info.get("last_failure", 0) < reset_seconds:
            logger.warning(
                "Circuit breaker OPEN for intent detection model %s. Failing fast.",
                model,
            )
            return True
        logger.info("Resetting circuit breaker for intent detection model %s", model)
        failures[model] = _fresh()
    return False


def record_failure(
    failures: Dict[str, BreakerState], model: str, threshold: int
) -> None:
    """Count one failure against ``model`` and log when the breaker trips."""
    if model not in failures:
        failures[model] = _fresh()
    failures[model]["count"] += 1
    failures[model]["last_failure"] = time.time()
    count = failures[model]["count"]
    if count >= threshold:
        logger.error(
            "Circuit breaker tripped for intent detection model %s after %s failures",
            model,
            count,
        )


def record_success(failures: Dict[str, BreakerState], model: str) -> None:
    """Reset ``model``'s failure counter after a usable answer."""
    if model in failures:
        failures[model] = _fresh()
