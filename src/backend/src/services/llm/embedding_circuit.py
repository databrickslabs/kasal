"""The embeddings circuit breaker: fail fast after consecutive failures.

One circuit per provider. After ``threshold`` consecutive failures the circuit
is open and calls fail fast instead of hammering a broken endpoint. The first
call after ``reset_seconds`` closes it again, and so does any success.

The failure counts live in a dict the caller owns (``embeddings`` keeps it as
``_embedding_failures``), shaped ``{provider: {"count": n, "last_failure": t}}``.
"""

import time
from typing import Dict

from src.core.logger import LoggerManager

embedding_logger = LoggerManager.get_instance().documentation_embedding


class ProviderCircuit:
    """Consecutive-failure circuit breaker keyed by embedding provider."""

    def __init__(
        self,
        failures: Dict[str, Dict[str, float]],
        *,
        threshold: int,
        reset_seconds: float,
    ) -> None:
        self.failures = failures
        self.threshold = threshold
        self.reset_seconds = reset_seconds

    def is_open(self, provider: str) -> bool:
        """True while ``provider`` fails fast; closes the circuit after the cooldown."""
        current_time = time.time()
        if provider not in self.failures:
            return False
        failure_info = self.failures[provider]
        failure_count = failure_info.get("count", 0)
        last_failure_time = failure_info.get("last_failure", 0)
        if failure_count < self.threshold:
            return False
        if current_time - last_failure_time < self.reset_seconds:
            embedding_logger.warning(
                "Circuit breaker OPEN for %s embeddings. Failing fast.", provider
            )
            return True
        embedding_logger.info("Resetting circuit breaker for %s embeddings", provider)
        self.failures[provider] = {"count": 0, "last_failure": 0}
        return False

    def record_success(self, provider: str) -> None:
        if provider in self.failures:
            self.failures[provider] = {"count": 0, "last_failure": 0}

    def record_failure(self, provider: str) -> None:
        if provider not in self.failures:
            self.failures[provider] = {"count": 0, "last_failure": 0}
        self.failures[provider]["count"] += 1
        self.failures[provider]["last_failure"] = time.time()

        failure_count = self.failures[provider]["count"]
        if failure_count >= self.threshold:
            embedding_logger.error(
                "Circuit breaker tripped for %s embeddings after %s failures",
                provider,
                failure_count,
            )
