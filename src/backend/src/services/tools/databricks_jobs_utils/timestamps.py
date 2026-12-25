"""Epoch-millisecond timestamps, as the Jobs API reports them."""

from __future__ import annotations

from datetime import datetime

from src.services.tools.databricks_jobs_utils.log import logger

#: ``2024-01-31 09:05``
MINUTES = "%Y-%m-%d %H:%M"
#: ``2024-01-31 09:05:00``
SECONDS = "%Y-%m-%d %H:%M:%S"


def as_epoch_ms(value: object) -> int | float:
    """``value`` as a number of milliseconds.

    Raises TypeError for anything else: a non-numeric timestamp has always
    failed the whole reply, and the tool's callers report that failure.
    """
    if isinstance(value, (int, float)):
        return value
    raise TypeError(f"epoch milliseconds must be a number, not {type(value).__name__}")


def format_epoch_ms(value: object, fmt: str) -> str | None:
    """``value`` (epoch milliseconds) in local time, formatted with ``fmt``.

    None when the value is absent or zero, or out of range. Raises TypeError
    for a value that is not a number.
    """
    if not value:
        return None
    millis = as_epoch_ms(value)
    try:
        return datetime.fromtimestamp(millis / 1000).strftime(fmt)
    except (ValueError, OSError, OverflowError) as e:
        logger.debug("Failed to parse timestamp %s: %s", millis, e)
        return None
