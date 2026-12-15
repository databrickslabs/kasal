"""Dimension keys of the same type on both sides of a comparison (pure, pandas).

A dimension can be text in the semantic model and a number in the source table
(a company code, a plant, a year). pandas refuses to merge a text column with an
integer column ("You are trying to merge on object and int64 columns"), and that
one refusal used to end the comparison of the whole view.

``align_key_types`` makes the two key columns mergeable before the merge:

- both numbers: left as they are (a number column read as ``object`` becomes numeric);
- both text, or one side without any value: left as they are;
- a number on one side and text on the other: **both are compared as text**. A
  whole number is written without a decimal part (``100.0`` -> ``"100"``), so an
  integer key matches its text spelling. Nothing else is normalised: ``"0100"``
  and ``100`` stay different keys, and the note says how many keys were found on
  both sides, so a view where nothing matches for that reason is recognisable.

The note never quotes a key value.
"""

from __future__ import annotations

import math
from typing import Optional

import pandas as pd
from pandas.api import types as pdt

_NUMBER, _TEXT, _EMPTY = "number", "text", "empty"


def _is_number(value: object) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _kind(series: pd.Series) -> str:
    """``number``, ``text`` or ``empty`` (no non-blank value) for a key column."""
    present = series.dropna()
    if present.empty:
        return _EMPTY
    if pdt.is_bool_dtype(series.dtype):
        return _TEXT
    if pdt.is_numeric_dtype(series.dtype):
        return _NUMBER
    return _NUMBER if all(_is_number(v) for v in present) else _TEXT


def key_text(value: object) -> object:
    """A key as text; a blank stays blank and a whole number loses its ``.0``."""
    if value is None or value is pd.NA or value is pd.NaT:
        return None
    if isinstance(value, float):
        if math.isnan(value):
            return None
        if value.is_integer():
            return str(int(value))
    return str(value)


def _as_text(series: pd.Series) -> pd.Series:
    return series.map(key_text).astype(object)


def align_key_types(
    left: pd.DataFrame,
    right: pd.DataFrame,
    key: str,
    left_name: str = "the metric view",
    right_name: str = "Power BI",
) -> tuple[pd.DataFrame, pd.DataFrame, Optional[str]]:
    """``(left, right, note)`` with ``key`` mergeable on both sides.

    ``note`` is set only when one side holds numbers and the other text, and the
    keys were therefore compared as text; ``None`` otherwise. The frames are
    copied only when a column has to change.
    """
    if key not in left.columns or key not in right.columns:
        return left, right, None
    left_kind, right_kind = _kind(left[key]), _kind(right[key])
    if _EMPTY in (left_kind, right_kind):
        # Nothing to match on one side; only the dtype could make the merge raise.
        if left[key].dtype != right[key].dtype:
            left, right = left.copy(), right.copy()
            left[key] = left[key].astype(object)
            right[key] = right[key].astype(object)
        return left, right, None
    if left_kind == right_kind:
        if left_kind == _NUMBER:
            left = _numeric(left, key)
            right = _numeric(right, key)
        return left, right, None

    left, right = left.copy(), right.copy()
    left[key] = _as_text(left[key])
    right[key] = _as_text(right[key])
    left_keys = set(left[key].dropna())
    right_keys = set(right[key].dropna())
    note = (
        f"dimension '{key}' is {left_kind} in {left_name} and {right_kind} in "
        f"{right_name}; its values were compared as text "
        f"({len(left_keys & right_keys)} of {len(left_keys | right_keys)} "
        "distinct values found on both sides)"
    )
    return left, right, note


def _numeric(frame: pd.DataFrame, key: str) -> pd.DataFrame:
    """A number key held in an ``object`` column, as a numeric column."""
    if pdt.is_numeric_dtype(frame[key].dtype):
        return frame
    frame = frame.copy()
    frame[key] = pd.to_numeric(frame[key])
    return frame
