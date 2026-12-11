"""Grain-aware period-range helpers (pure).

Deliberately minimal: month-grain fiscper ("YYYYNNN") plus the grain-independent
operations (filtering a period to its reference years, excluding the still-open
current period, and normalising a snapshot load date). Extend when a real
quarter-/year-grain UCMV enters scope rather than guessing the shape now.
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Sequence
from datetime import date, datetime, timezone
from typing import Optional

import pandas as pd


def matches_reference_years(period: str, reference_years: Sequence[object]) -> bool:
    """True if ``period`` (fiscper "YYYYNNN" for month grain, or a bare year)
    falls within ``reference_years`` — matched on the leading 4 characters,
    which is correct for both shapes. An empty ``reference_years`` means "no year
    filter": every period matches (reconciliation across all years)."""
    if not reference_years:
        return True
    ref = {str(y) for y in reference_years}
    return str(period)[:4] in ref


def current_period(reference_date: Optional[date] = None) -> str:
    """The current, still-open period, "YYYYNNN"-shaped (month grain)."""
    d = reference_date or datetime.now(timezone.utc).date()
    return f"{d.year:04d}{d.month:03d}"


def is_closed_period(period: str, reference_date: Optional[date] = None) -> bool:
    """True if ``period`` is fully closed (strictly before the current one).

    The current, still-accruing period can have partial data on only one side
    (a mid-month UCMV or PBI refresh), which is not blank on either side and
    produces a spurious mismatch — so it is excluded from comparison entirely.
    """
    return str(period) < current_period(reference_date)


def normalize_snapshot_date(value: object) -> str:
    """Accept only exact dates or midnight timestamps; never silently truncate
    intraday data."""
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, date):
        return value.isoformat()
    else:
        parsed = datetime.fromisoformat(str(value))
    if (
        parsed.hour
        or parsed.minute
        or parsed.second
        or parsed.microsecond
        or parsed.tzinfo
    ):
        raise ValueError(
            f"Expected an unzoned snapshot date at midnight, got {value!r}"
        )
    return parsed.date().isoformat()


#: The period key of a row with no period (a fact row that matches no calendar row). Power BI
#: shows these rows as the blank member of the calendar column, the metric view as a NULL
#: group: one key on both sides, so they are compared like any closed period.
BLANK_PERIOD = "(blank)"
_BLANK_TEXTS = frozenset({"", "none", "nan", "nat", "<na>", "null"})


def period_key(value: object) -> str:
    """A period as text, every spelling of "no period" as :data:`BLANK_PERIOD`."""
    if value is None or value is pd.NA or value is pd.NaT:
        return BLANK_PERIOD
    if isinstance(value, float) and math.isnan(value):
        return BLANK_PERIOD
    text = str(value)
    return BLANK_PERIOD if text.strip().lower() in _BLANK_TEXTS else text


def with_blank_periods(frame: pd.DataFrame) -> pd.DataFrame:
    """``frame`` with its ``period`` column as :func:`period_key` text (a copy)."""
    if "period" not in frame.columns:
        return frame
    out = frame.copy()
    out["period"] = out["period"].map(period_key).astype(object)
    return out


def periods_power_bi_lacks(
    ucmv_periods: Iterable[object], pbi_periods: Iterable[object]
) -> list[str]:
    """The metric view's periods Power BI returned no row for, sorted.

    Power BI returns a row where at least one measure has a value. A period it returns
    nothing for, for any member and any measure, is one the model does not show: history
    before its calendar starts, or rows its refresh does not load. The metric view's values
    there are not wrong, there is nothing to compare them with, so they are left out and
    counted. When the two sides share no period at all, nothing is left out: that is a
    period format that does not match, and it has to stay visible.
    """
    ucmv = {str(p) for p in ucmv_periods}
    pbi = {str(p) for p in pbi_periods}
    if not ucmv & pbi:
        return []
    return sorted(ucmv - pbi)
