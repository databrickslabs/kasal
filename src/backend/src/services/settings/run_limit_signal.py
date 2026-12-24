"""The run-limit setting: its identity, its parsing, and the signal of its latest write.

Settings owns this leaf. The writer (``EngineConfigService``) records a change
here in-process; the run gate (``execution/run_admission``) consumes it. The
dependency keeps pointing one way: execution imports settings, never the other
way round, and this module imports neither package.

A written value applies at once (the row may not be committed yet, so a re-read
could see the old value). A delete only asks the gate to re-read. Other server
processes pick the change up on their next re-read.
"""

import asyncio
import logging
from dataclasses import dataclass
from typing import List, Optional, Protocol

logger = logging.getLogger(__name__)

CONFIG_ENGINE_NAME = "kasal"
CONFIG_KEY = "max_concurrent_runs"


class RunLimitRow(Protocol):
    """The engine-config row fields the run limit reads (an EngineConfig)."""

    @property
    def engine_name(self) -> object: ...

    @property
    def config_key(self) -> object: ...

    @property
    def config_value(self) -> object: ...

    @property
    def enabled(self) -> object: ...


@dataclass(frozen=True)
class LimitChange:
    """What a write did to the run limit.

    ``invalidate`` True means "re-read the configured value"; otherwise
    ``configured`` is the value written (None: the row is gone or disabled).
    """

    configured: Optional[int] = None
    invalidate: bool = False


_pending: Optional[LimitChange] = None
_watchers: List["asyncio.Future[bool]"] = []


def configured_limit_of(row: Optional[RunLimitRow]) -> Optional[int]:
    """The limit an engine-config row sets, or None (no row, disabled, junk)."""
    if row is None or getattr(row, "enabled", True) is False:
        return None
    try:
        return int(str(row.config_value).strip())
    except (TypeError, ValueError):
        logger.warning(
            "[run_admission] ignoring non-integer %s=%r",
            CONFIG_KEY,
            row.config_value,
        )
        return None


def record_written(row: RunLimitRow) -> None:
    """A run-limit row was written in this process: apply its value at once."""
    if (
        getattr(row, "engine_name", None) == CONFIG_ENGINE_NAME
        and getattr(row, "config_key", None) == CONFIG_KEY
    ):
        _publish(LimitChange(configured=configured_limit_of(row)))


def record_deleted(engine_name: Optional[str]) -> None:
    """An engine-config row was deleted: the gate must re-read the limit."""
    if engine_name == CONFIG_ENGINE_NAME:
        _publish(LimitChange(invalidate=True))


def take() -> Optional[LimitChange]:
    """Consume the latest unread change, if any."""
    global _pending
    change, _pending = _pending, None
    return change


def watch() -> "asyncio.Future[bool]":
    """A future that resolves on the next change (for a queued run to wake on)."""
    watcher: "asyncio.Future[bool]" = asyncio.get_running_loop().create_future()
    _watchers[:] = [w for w in _watchers if not w.done()]
    _watchers.append(watcher)
    return watcher


def _publish(change: LimitChange) -> None:
    global _pending
    _pending = change
    for watcher in _watchers:
        if not watcher.done():
            try:
                watcher.set_result(True)
            except RuntimeError:
                # Its event loop is gone (a test that ended mid-wait).
                pass
    _watchers.clear()
