"""Calendar match probe on the warehouse (counts only).

A prior-year or other window measure reads the calendar through a join of the view's source:
a fact row the calendar does not match has a NULL window key, and the window reads NULL (see
``calendar_match``). When the key formats differ (``'2024001'`` against ``'2024-01-01'``) no row
matches, every prior-year value is NULL, and nothing else in the run says so.

For each window key of the deployed view (the dimension the window orders by) this counts, in one
query per view, the fact rows and the rows whose key is not NULL after the view's own joins:

    SELECT COUNT(*) AS fact_rows, COUNT(<key expr>) AS matched_0, ...
    FROM <source> AS source LEFT JOIN <calendar> AS <alias> ON <on> ...

Only those counts leave this module. The deployed definition is read with ``DESCRIBE TABLE
EXTENDED ... AS JSON`` through the same injected executor (``execute(sql) -> (DataFrame, err)``).
A key is flagged when the share of matched rows is below ``LOW_MATCH_SHARE`` (0 included).
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence

from ...metric_view_deployer_utils.definition import deployed_spec
from .runner import UcmvExecutor

#: A key matching fewer than this share of the fact rows is flagged.
LOW_MATCH_SHARE = 0.05

Spec = Mapping[str, object]


def _quoted(name: str) -> str:
    return ".".join("`" + part.replace("`", "``") + "`" for part in name.split("."))


def _maps(value: object) -> list[Mapping[str, object]]:
    """The mapping entries of a YAML list (anything else is no entries)."""
    if not isinstance(value, list):
        return []
    return [entry for entry in value if isinstance(entry, Mapping)]


def _joins(spec: Spec) -> list[Mapping[str, object]]:
    return [j for j in _maps(spec.get("joins")) if j.get("name")]


def _join_on(join: Mapping[str, object]) -> str:
    return str(join.get("join_on") or join.get("on") or "")


def _windows(measure: Mapping[str, object]) -> list[Mapping[str, object]]:
    window = measure.get("window")
    if isinstance(window, Mapping):
        return [window]
    return _maps(window)


def window_keys(spec: Spec) -> list[tuple[str, str]]:
    """``(dimension, expression)`` of each key a window of the view orders by, in order."""
    dims = {
        str(d.get("name")): str(d.get("expr") or "")
        for d in _maps(spec.get("dimensions"))
        if d.get("name")
    }
    keys: list[tuple[str, str]] = []
    for measure in _maps(spec.get("measures")):
        for window in _windows(measure):
            order = str(window.get("order") or "")
            expr = dims.get(order, "")
            if expr and (order, expr) not in keys:
                keys.append((order, expr))
    return keys


def probe_sql(spec: Spec, keys: Sequence[tuple[str, str]]) -> str:
    """The one count query of a view's window keys (see the module docstring)."""
    counts = ["COUNT(*) AS fact_rows"]
    counts += [f"COUNT({expr}) AS matched_{i}" for i, (_name, expr) in enumerate(keys)]
    sql = (
        "SELECT "
        + ", ".join(counts)
        + f"\nFROM {_quoted(str(spec.get('source') or ''))} AS source"
    )
    for join in _joins(spec):
        sql += (
            f"\nLEFT JOIN {_quoted(str(join.get('source') or ''))} AS "
            f"{_quoted(str(join['name']))} ON {_join_on(join)}"
        )
    return sql


def _count(value: object) -> int:
    if isinstance(value, (int, float, str)) and str(value).strip():
        return int(float(value))
    return 0


def _warning(view: str, spec: Spec, key: str, expr: str, fact_rows: int) -> str:
    joins = "; ".join(f"{j.get('name')} on {_join_on(j)}" for j in _joins(spec))
    return (
        f"calendar match: none of the {fact_rows} rows of {spec.get('source')} "
        f"(view {view}) matches the calendar on the key {key} = {expr}"
        + (f" (joins: {joins})" if joins else "")
        + "; a prior-year or other window on this key reads NULL. Check that the key "
        "formats agree (for example 'YYYYPPP' against 'YYYY-MM-DD')."
    )


def parse_probe_row(
    row: Sequence[object],
    view: str,
    spec: Spec,
    keys: Sequence[tuple[str, str]],
) -> dict[str, object]:
    """The verdicts of one probe row: per key, the matched share and a warning when low."""
    fact_rows = _count(row[0])
    results: list[dict[str, object]] = []
    warnings: list[str] = []
    for i, (name, expr) in enumerate(keys):
        matched = _count(row[1 + i])
        share = (matched / fact_rows) if fact_rows else None
        low = fact_rows > 0 and matched / fact_rows < LOW_MATCH_SHARE
        results.append(
            {
                "key": name,
                "expression": expr,
                "fact_rows": fact_rows,
                "matched_rows": matched,
                "matched_share": share,
                "low": low,
            }
        )
        if low:
            warnings.append(_warning(view, spec, name, expr, fact_rows))
    status = "warn" if warnings else "ok"
    if fact_rows == 0:
        status = "no_fact_rows"
    return {"status": status, "keys": results, "warning": " ".join(warnings)}


def describe_spec(executor: UcmvExecutor, view: str) -> Spec | None:
    """The parsed deployed definition of ``view``, or None when it is not a metric view."""
    df, err = executor.execute(f"DESCRIBE TABLE EXTENDED {_quoted(view)} AS JSON")
    if df is None or df.empty:
        raise RuntimeError(f"DESCRIBE returned no row: {err}")
    doc = json.loads(str(df.iloc[0, 0]))
    text = doc.get("view_text") if isinstance(doc, dict) else None
    return deployed_spec(text) if isinstance(text, str) else None


def check_calendar_match(executor: UcmvExecutor, view: str) -> dict[str, object]:
    """The calendar match of one deployed view. Never raises: a failure is its status."""
    try:
        spec = describe_spec(executor, view)
    except Exception as e:  # noqa: BLE001 — the probe is advisory; the run carries on
        return {"status": "not_checked", "reason": str(e)[:300]}
    if spec is None:
        return {"status": "not_checked", "reason": "no metric view definition"}
    keys = window_keys(spec)
    if not keys:
        return {"status": "no_window"}
    if not _joins(spec):
        return {"status": "no_calendar_join"}
    df, err = executor.execute(probe_sql(spec, keys))
    if df is None or df.empty:
        return {"status": "not_checked", "reason": str(err)[:300] or "no row"}
    return parse_probe_row(df.iloc[0].tolist(), view, spec, keys)


def warnings_of(views: Mapping[str, Mapping[str, object]]) -> list[str]:
    """The calendar warnings of a run, one per flagged view, for the run's warnings."""
    out: list[str] = []
    for name, view in views.items():
        check = view.get("calendar_match")
        if isinstance(check, Mapping) and check.get("warning"):
            out.append(f"{name}: {check['warning']}")
    return out
