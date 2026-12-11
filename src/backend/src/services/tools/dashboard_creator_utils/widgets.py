"""Lakeview widget specs for one mapped Power BI visual.

Two dataset modes:

* ``metric_view`` (default): the dataset IS the UC metric view (``asset_name``). Widget fields
  are ``MEASURE(`m`)`` and plain dimension columns, so the dashboard evaluates every measure
  at the grain of the widget and under every filter, which is the only way ratios, distinct
  counts and other non-additive measures stay right.
* ``sql``: one SQL dataset per visual, grouped exactly by the visual's dimensions
  (``MEASURE(`m`) AS `m```); widget fields re-aggregate one row per group with ``SUM``,
  which is exact at that grain.

Every builder returns ``(widget, status, note)``. ``status`` / ``note`` start from the visual
rule and are lowered when the visual lacks what the chart needs (e.g. a pie without a
category becomes a counter). A measure's number format is carried as the Lakeview format of
its encoding (see ``number_formats``); a format that cannot be mapped is left out and named in
the note.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field

from .number_formats import lakeview_format
from .visual_types import VisualRule

METRIC_VIEW = "metric_view"
SQL = "sql"


def quote(name: str) -> str:
    """Back-quote an identifier for a widget field expression."""
    return "`" + str(name).replace("`", "``") + "`"


def label(name: str) -> str:
    return str(name).replace("_", " ").strip().title() or str(name)


@dataclass
class VisualFields:
    dims: list[str]
    measures: list[str]
    mode: str = METRIC_VIEW
    names: dict[str, str] = field(default_factory=dict)  # measure -> field name
    #: measure -> metric-view ``format`` of the measure (absent: the Lakeview default)
    formats: Mapping[str, Mapping[str, object]] = field(default_factory=dict)
    #: measure -> Lakeview ``format`` object (counters, charts and table columns), computed once
    lv_formats: dict[str, dict[str, object]] = field(default_factory=dict)
    #: why a measure's format was left out, one entry per measure
    format_notes: list[str] = field(default_factory=list)

    def __post_init__(self) -> None:
        for m in self.measures:
            fmt = self.formats.get(m)
            if not fmt:
                continue
            obj, why = lakeview_format(fmt)
            if obj is not None:
                self.lv_formats[m] = obj
            else:
                self.format_notes.append(f"{m}: {why} (Lakeview default)")

    def query_fields(self) -> list[dict[str, str]]:
        out = [{"name": d, "expression": quote(d)} for d in self.dims]
        for m in self.measures:
            name = m if m not in self.dims else f"{m}_value"
            self.names[m] = name
            expr = (
                f"MEASURE({quote(m)})"
                if self.mode == METRIC_VIEW
                else f"SUM({quote(m)})"
            )
            out.append({"name": name, "expression": expr})
        return out

    def measure_field(self, m: str) -> str:
        return self.names.get(m, m)


def _axis(
    field_name: str,
    scale: str,
    display: str,
    fmt: Mapping[str, object] | None = None,
) -> dict[str, object]:
    spec: dict[str, object] = {
        "fieldName": field_name,
        "scale": {"type": scale},
        "displayName": display,
    }
    if fmt:
        spec["format"] = dict(fmt)
    return spec


def _frame(title: str, shown: bool = True) -> dict[str, object]:
    if not shown:
        return {"showTitle": False}
    return {"showTitle": True, "title": title}


def _table(f: VisualFields, title: str, shown: bool = True) -> dict[str, object]:
    columns: list[dict[str, object]] = [
        {"fieldName": d, "displayName": label(d)} for d in f.dims
    ]
    for m in f.measures:
        column: dict[str, object] = {
            "fieldName": f.measure_field(m),
            "displayName": label(m),
        }
        if m in f.lv_formats:
            column["format"] = dict(f.lv_formats[m])
        columns.append(column)
    return {
        "version": 2,
        "widgetType": "table",
        "encodings": {"columns": columns},
        "frame": _frame(title, shown),
    }


def _counter(f: VisualFields, title: str, shown: bool = True) -> dict[str, object]:
    m = f.measures[0]
    value: dict[str, object] = {
        "fieldName": f.measure_field(m),
        "displayName": label(m),
    }
    if m in f.lv_formats:
        value["format"] = dict(f.lv_formats[m])
    return {
        "version": 2,
        "widgetType": "counter",
        "encodings": {"value": value},
        "frame": _frame(title, shown),
    }


def _chart(
    f: VisualFields, rule: VisualRule, title: str, shown: bool = True
) -> dict[str, object]:
    category = f.dims[0]
    series = f.dims[1] if len(f.dims) > 1 else ""
    cat_axis = _axis(category, "categorical", label(category))
    if len(f.measures) > 1 and not series:
        value_axis: dict[str, object] = {
            "scale": {"type": "quantitative"},
            "fields": [
                {"fieldName": f.measure_field(m), "displayName": label(m)}
                for m in f.measures
            ],
        }
    else:
        m = f.measures[0]
        value_axis = _axis(
            f.measure_field(m), "quantitative", label(m), f.lv_formats.get(m)
        )
    x, y = (value_axis, cat_axis) if rule.horizontal else (cat_axis, value_axis)
    encodings: dict[str, object] = {"x": x, "y": y}
    if series:
        encodings["color"] = _axis(series, "categorical", label(series))
    spec: dict[str, object] = {
        "version": rule.version,
        "widgetType": rule.widget,
        "encodings": encodings,
        "frame": _frame(title, shown),
    }
    if (
        rule.widget == "bar"
        and rule.stacking == "group"
        and (series or len(f.measures) > 1)
    ):
        spec["mark"] = {"layout": "group"}
    return spec


def _pie(f: VisualFields, title: str, shown: bool = True) -> dict[str, object]:
    m, category = f.measures[0], f.dims[0]
    return {
        "version": 3,
        "widgetType": "pie",
        "encodings": {
            "angle": _axis(
                f.measure_field(m), "quantitative", label(m), f.lv_formats.get(m)
            ),
            "color": _axis(category, "categorical", label(category)),
        },
        "frame": _frame(title, shown),
    }


def _scatter(f: VisualFields, title: str, shown: bool = True) -> dict[str, object]:
    mx, my = f.measures[0], f.measures[1]
    encodings: dict[str, object] = {
        "x": _axis(
            f.measure_field(mx), "quantitative", label(mx), f.lv_formats.get(mx)
        ),
        "y": _axis(
            f.measure_field(my), "quantitative", label(my), f.lv_formats.get(my)
        ),
    }
    if f.dims:
        encodings["color"] = _axis(f.dims[0], "categorical", label(f.dims[0]))
    return {
        "version": 3,
        "widgetType": "scatter",
        "encodings": encodings,
        "frame": _frame(title, shown),
    }


def _join(*notes: str) -> str:
    return "; ".join(n for n in notes if n)


def build_spec(
    f: VisualFields, rule: VisualRule, title: str, shown: bool = True
) -> tuple[dict[str, object], str, str]:
    """``(spec, status, note)`` for one visual; downgrades when required fields are missing.

    ``shown`` False builds the widget without a title (the Power BI visual has none).
    """
    status, note = rule.status, _join(rule.note, *f.format_notes)
    if f.format_notes and status == "mapped":
        status = "approximated"
    if not f.measures:
        if f.dims:
            return (
                _table(f, title, shown),
                "approximated",
                _join(note, "no measure: shown as a table of its columns"),
            )
        return {}, "unmapped", "no dimension or measure mapped"
    if rule.widget == "counter":
        return _counter(f, title, shown), status, note
    if rule.widget == "table":
        return _table(f, title, shown), status, note
    if rule.widget == "scatter" and len(f.measures) < 2:
        if f.dims:
            return (
                _chart(f, VisualRule("bar", 3, "approximated"), title, shown),
                "approximated",
                _join(note, "scatter with one measure shown as bars"),
            )
        return (
            _counter(f, title, shown),
            "approximated",
            _join(note, "scatter with one measure and no category shown as counter"),
        )
    if not f.dims:
        return (
            _counter(f, title, shown),
            "approximated",
            _join(note, "no category: shown as counter"),
        )
    if rule.widget == "pie":
        return _pie(f, title, shown), status, note
    if rule.widget == "scatter":
        return _scatter(f, title, shown), status, note
    spec = _chart(f, rule, title, shown)
    if rule.stacking == "percent":
        status, note = (
            "approximated",
            _join(note, "100 % stacking shown as stacked values"),
        )
    return spec, status, note


def widget_size(widget_type: str) -> tuple[int, int]:
    """Grid ``(width, height)`` on the 6-column canvas."""
    if widget_type == "counter":
        return 2, 3
    if widget_type == "table":
        return 6, 6
    return 3, 6
