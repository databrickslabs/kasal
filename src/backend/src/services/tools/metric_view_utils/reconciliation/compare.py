"""Join / delta / tolerance / summary logic (pure, pandas).

Joins the UCMV-side and PBI-side results on (dimension, period), computes a
per-cell delta, decides ``within_tolerance`` (absolute or relative), and rolls
up to a per-measure summary. Output is a long, one-row-per-cell frame plus a
per-measure summary — the shape the "431/467 at 100%, 99.84% of cells" headline
is computed from.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Sequence
from datetime import datetime, timezone
from typing import Optional

import numpy as np
import pandas as pd
import pandas.api.types as pdt

from .key_types import align_key_types
from .mapping import Measure, UCMVMapping
from .periods import (
    BLANK_PERIOD,
    is_closed_period,
    matches_reference_years,
    normalize_snapshot_date,
    with_blank_periods,
)
from .weeks import closed_weeks, week_key

LONG_FORMAT_COLUMNS = [
    "run_id",
    "run_timestamp",
    "ucmv_table",
    "pbi_semantic_model_id",
    "period",
    "dimension_type",
    "dimension",
    "ucmv_kbi_name",
    "pbi_kbi_name",
    "pbi_sub_kbi_name",
    "pbi_sub_kbi_name2",
    "ucmv_value",
    "pbi_value",
    "delta",
    "within_tolerance",
]


def compare(
    ucmv_df: pd.DataFrame,
    pbi_df: pd.DataFrame,
    mapping: UCMVMapping,
    dimension_name: str,
    reference_years: Sequence[object],
) -> pd.DataFrame:
    """Wide comparison: one row per (dimension, period), one
    ``<measure>_ucmv``/``_pbi``/``_delta`` triple per measure."""
    grain = mapping.binding.time_dimension.grain
    snapshot = grain == "snapshot"
    if snapshot:
        ucmv_df, pbi_df = ucmv_df.copy(), pbi_df.copy()
        for frame in (ucmv_df, pbi_df):
            frame["period"] = frame["period"].map(normalize_snapshot_date)
            if frame.duplicated([dimension_name, "period"]).any():
                raise ValueError(
                    "Duplicate dimension/snapshot keys would multiply comparison rows."
                )
        ucmv_df = ucmv_df[
            _rows_where(ucmv_df, lambda p: matches_reference_years(p, reference_years))
        ]
        periods = set(ucmv_df["period"])
        pbi_df = pbi_df[pbi_df["period"].isin(periods)]
    elif grain == "week":
        # Week keys: every spelling -> YYYYWW; blank keys drop out; only weeks
        # before the metric view's open latest week are compared.
        ucmv_df, pbi_df = ucmv_df.copy(), pbi_df.copy()
        ucmv_df["period"] = ucmv_df["period"].map(week_key)
        pbi_df["period"] = pbi_df["period"].map(week_key)
        closed = closed_weeks(ucmv_df["period"])
        ucmv_df = ucmv_df[
            _rows_where(
                ucmv_df,
                lambda p: p in closed and matches_reference_years(p, reference_years),
            )
        ].reset_index(drop=True)
        pbi_df = pbi_df[
            _rows_where(
                pbi_df,
                lambda p: p in closed and matches_reference_years(p, reference_years),
            )
        ].reset_index(drop=True)
    else:
        # A row with no period is the blank member on both sides: compared as one key.
        ucmv_df = with_blank_periods(ucmv_df)
        pbi_df = with_blank_periods(pbi_df)
        ucmv_df = ucmv_df[_rows_where(ucmv_df, _comparable_period)].reset_index(
            drop=True
        )
        pbi_df = pbi_df[
            _rows_where(
                pbi_df,
                lambda p: (
                    _comparable_period(p)
                    and matches_reference_years(p, reference_years)
                ),
            )
        ].reset_index(drop=True)

    measures = mapping.resolved_measures()
    # A measure one side has no column for (Power BI returns no row where every measure of a
    # query is blank) is blank there; with the column on both sides the merge suffixes it.
    ucmv_df = _numeric_measures(ucmv_df, measures)
    pbi_df = _numeric_measures(pbi_df, measures)
    # A dimension that is text on one side and a number on the other is compared as text
    # (key_types.py); the caller that wants the note aligns first and reports it.
    ucmv_df, pbi_df, _note = align_key_types(ucmv_df, pbi_df, dimension_name)
    merged = ucmv_df.merge(
        pbi_df,
        on=[dimension_name, "period"],
        how="outer",
        suffixes=("_ucmv", "_pbi"),
        indicator=True,
    )
    for m in measures:
        ucmv_col = f"{m.ucmv_measure}_ucmv"
        pbi_col = f"{m.ucmv_measure}_pbi"
        delta_col = f"{m.ucmv_measure}_delta"
        # A measure absent from one side entirely (KeyError-safe): create as NA.
        if ucmv_col not in merged:
            merged[ucmv_col] = pd.NA
        if pbi_col not in merged:
            merged[pbi_col] = pd.NA
        if snapshot:
            ucmv_blank = merged[ucmv_col].isna() | (
                m.null_equals_zero & merged[ucmv_col].eq(0).fillna(False)
            )
            pbi_blank = merged[pbi_col].isna() | (
                m.null_equals_zero & merged[pbi_col].eq(0).fillna(False)
            )
            matching_blank = ucmv_blank & pbi_blank & merged["_merge"].eq("both")
            merged[delta_col] = (merged[ucmv_col] - merged[pbi_col]).mask(
                matching_blank, 0
            )
        else:
            merged[delta_col] = (
                merged[ucmv_col].fillna(0) - merged[pbi_col].fillna(0)
            ).round(6)

    cols = [dimension_name, "period"] + [
        f"{m.ucmv_measure}{s}" for m in measures for s in ("_ucmv", "_pbi", "_delta")
    ]
    return merged[cols].sort_values([dimension_name, "period"]).reset_index(drop=True)


def _rows_where(frame: pd.DataFrame, keep: Callable[[str], bool]) -> pd.Series:
    """A boolean row mask over ``frame["period"]``. Built as a bool Series even when the
    frame has no rows: ``frame[empty object Series]`` selects COLUMNS, and the frame
    loses its key columns (the merge then fails with ``KeyError: '<dimension>'``)."""
    return pd.Series(
        [bool(keep(p)) for p in frame["period"]], index=frame.index, dtype=bool
    )


def _comparable_period(period: object) -> bool:
    """A closed period, or the blank one (no calendar row: never the open period)."""
    return period == BLANK_PERIOD or is_closed_period(str(period))


def _numeric_measures(frame: pd.DataFrame, measures: Sequence[Measure]) -> pd.DataFrame:
    """Every measure column present and numeric: a missing one is blank (NaN), and a
    column of NA objects (a measure Power BI gave no value for) becomes NaN, so the
    delta is arithmetic. Text the parser could not read is already NaN here."""
    frame = frame.copy()
    for m in measures:
        name = m.ucmv_measure
        if name not in frame.columns:
            frame[name] = np.nan
        elif not pdt.is_numeric_dtype(frame[name].dtype):
            frame[name] = pd.to_numeric(frame[name], errors="coerce")
    return frame


_FLOAT_NOISE = 1e-9  # relative: what double arithmetic alone can differ by


def _within_tolerance(sub: pd.DataFrame, m: Measure) -> pd.Series:
    if m.tolerance_kind == "absolute":
        # Floating-point noise grows with the value: at 7e12 two equal sums differ by
        # a few thousandths. A difference below one part in a billion of the larger
        # value is not a difference; a real one stays far above it.
        size = pd.concat(
            [
                pd.to_numeric(sub["ucmv_value"], errors="coerce").abs(),
                pd.to_numeric(sub["pbi_value"], errors="coerce").abs(),
            ],
            axis=1,
        ).max(axis=1)
        allowed = (size.fillna(0) * _FLOAT_NOISE).clip(lower=m.tolerance_value)
        absolute: pd.Series = sub["delta"].abs() <= allowed
        return absolute
    denom: pd.Series = pd.to_numeric(sub["ucmv_value"], errors="coerce").abs()
    rel_ratio: pd.Series = sub["delta"].abs() / denom.replace(0, pd.NA)
    rel_ok: pd.Series = rel_ratio <= m.tolerance_value
    # A zero/blank ucmv_value with an exactly-zero delta means PBI is blank too —
    # an exact match, not an undefined ratio.
    zero_exact: pd.Series = (denom.isna() | (denom == 0)) & (sub["delta"].abs() <= 1e-9)
    within: pd.Series = rel_ok.fillna(False) | zero_exact
    return within


def to_long_format(
    wide_df: pd.DataFrame,
    mapping: UCMVMapping,
    dimension_name: str,
    run_id: Optional[str] = None,
    run_timestamp: Optional[datetime] = None,
) -> pd.DataFrame:
    """Melt the wide comparison into one row per (dimension x period x measure),
    with ``within_tolerance`` decided per cell."""
    run_id = run_id or str(uuid.uuid4())
    run_timestamp = run_timestamp or datetime.now(timezone.utc)
    binding = mapping.binding

    rows = []
    for m in mapping.resolved_measures():
        ucmv_col = f"{m.ucmv_measure}_ucmv"
        pbi_col = f"{m.ucmv_measure}_pbi"
        delta_col = f"{m.ucmv_measure}_delta"
        sub = wide_df[[dimension_name, "period", ucmv_col, pbi_col, delta_col]].copy()
        sub = sub.rename(
            columns={
                dimension_name: "dimension",
                ucmv_col: "ucmv_value",
                pbi_col: "pbi_value",
                delta_col: "delta",
            }
        )
        sub["run_id"] = run_id
        sub["run_timestamp"] = run_timestamp
        sub["ucmv_table"] = binding.ucmv_table
        sub["pbi_semantic_model_id"] = binding.pbi_semantic_model_id
        sub["dimension_type"] = dimension_name
        sub["ucmv_kbi_name"] = m.ucmv_measure
        sub["pbi_kbi_name"] = m.pbi_field_name
        sub["pbi_sub_kbi_name"] = m.switch_selector_value
        sub["pbi_sub_kbi_name2"] = m.switch_selector2_value
        sub["within_tolerance"] = _within_tolerance(sub, m)
        rows.append(sub)

    long_df = (
        pd.concat(rows, ignore_index=True)
        if rows
        else pd.DataFrame(columns=LONG_FORMAT_COLUMNS)
    )
    return long_df[LONG_FORMAT_COLUMNS]


_SUMMARY_ID_COLUMNS = [
    "ucmv_table",
    "ucmv_kbi_name",
    "pbi_kbi_name",
    "pbi_sub_kbi_name",
    "pbi_sub_kbi_name2",
]
_SUMMARY_COLUMNS = _SUMMARY_ID_COLUMNS + [
    "total",
    "aligned",
    "pct_aligned",
    "max_abs_delta",
    "n_periods",
    "periods_failing",
    "pct_periods_failing",
    "n_dims",
    "dims_failing",
    "pct_dims_failing",
]


def _axis_fail_breakdown(long_df: pd.DataFrame, axis_col: str) -> pd.DataFrame:
    per_axis = (
        long_df.groupby(_SUMMARY_ID_COLUMNS + [axis_col], dropna=False)[
            "within_tolerance"
        ]
        .agg(_cells="size", _aligned="sum")
        .reset_index()
    )
    per_axis["_axis_failing"] = per_axis["_aligned"] < per_axis["_cells"]
    return (
        per_axis.groupby(_SUMMARY_ID_COLUMNS, dropna=False)
        .agg(_n=(axis_col, "size"), _failing=("_axis_failing", "sum"))
        .reset_index()
    )


def summarize(long_df: pd.DataFrame) -> pd.DataFrame:
    """Per-measure alignment-rate summary, worst-aligned first, with a roll-up of
    the period/dimension failure breakdown."""
    if long_df.empty:
        return pd.DataFrame(columns=_SUMMARY_COLUMNS)

    grouped = long_df.groupby(_SUMMARY_ID_COLUMNS, dropna=False)
    out = grouped.agg(
        total=("delta", "size"),
        aligned=("within_tolerance", "sum"),
        max_abs_delta=("delta", lambda s: s.abs().max()),
    ).reset_index()
    out["pct_aligned"] = (100 * out["aligned"] / out["total"]).round(1)

    per_period = _axis_fail_breakdown(long_df, "period").rename(
        columns={"_n": "n_periods", "_failing": "periods_failing"}
    )
    per_dim = _axis_fail_breakdown(long_df, "dimension").rename(
        columns={"_n": "n_dims", "_failing": "dims_failing"}
    )
    out = out.merge(per_period, on=_SUMMARY_ID_COLUMNS, how="left").merge(
        per_dim, on=_SUMMARY_ID_COLUMNS, how="left"
    )
    out["pct_periods_failing"] = (
        100 * out["periods_failing"] / out["n_periods"]
    ).round(1)
    out["pct_dims_failing"] = (100 * out["dims_failing"] / out["n_dims"]).round(1)

    return out.sort_values(["pct_aligned"], ascending=[True])[
        _SUMMARY_COLUMNS
    ].reset_index(drop=True)


def _summarize_by(long_df: pd.DataFrame, extra_col: str) -> pd.DataFrame:
    cols = [
        "ucmv_table",
        "ucmv_kbi_name",
        "pbi_sub_kbi_name",
        "pbi_sub_kbi_name2",
        extra_col,
    ]
    if long_df.empty:
        return pd.DataFrame(
            columns=cols + ["total", "aligned", "pct_aligned", "max_abs_delta"]
        )
    grouped = long_df.groupby(cols, dropna=False)
    out = grouped.agg(
        total=("delta", "size"),
        aligned=("within_tolerance", "sum"),
        max_abs_delta=("delta", lambda s: s.abs().max()),
    ).reset_index()
    out["pct_aligned"] = (100 * out["aligned"] / out["total"]).round(1)
    return out.sort_values(["ucmv_kbi_name", extra_col]).reset_index(drop=True)


def summarize_by_period(long_df: pd.DataFrame) -> pd.DataFrame:
    """Alignment rate per (measure, period) — separates a trailing-edge data-lag
    pattern from a consistent failure."""
    return _summarize_by(long_df, "period")


def summarize_by_dimension(long_df: pd.DataFrame) -> pd.DataFrame:
    """Alignment rate per (measure, dimension value) — separates a
    dimension-specific pattern from an even failure."""
    return _summarize_by(long_df, "dimension")
