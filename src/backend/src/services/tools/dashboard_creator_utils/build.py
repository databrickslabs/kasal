"""Lakeview dashboard JSON + per-visual coverage report from the mapper output.

``build_dashboard`` returns ``(serialized_dashboard_dict, outcomes)``. One outcome per Power BI
visual (and per slicer column): ``visual_id``, ``page``, ``visual_type``, ``status``, ``widget``,
``note``. ``coverage`` summarises them; decorative visuals are counted but not in the share.

``build_pages`` is the same build with its parts kept (datasets, the views of each page), for
``features`` to add bookmark pages and drill-through filters to. ``extra_filters`` are filter
requests in the shape of resolved slicers; their outcomes come back apart from the visuals'.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field

from src.services.tools.metric_view_utils.sql_guard import is_read_only_select

from . import calendar_rows_filter
from .filters import filter_widget, slicer_fields
from .visual_types import rule_for
from .widgets import (
    METRIC_VIEW,
    SQL,
    VisualFields,
    build_spec,
    label,
    quote,
    widget_size,
)

_COLUMNS = 6
_FILTER_SIZE = (2, 2)
_MIGRATED = ("mapped", "approximated", "table_fallback", "filter")
_NOT_COUNTED = ("decorative",)

Outcome = dict[str, str]
Dashboard = dict[str, list[dict[str, object]]]


def safe_name(s: str) -> str:
    """Alphanumeric + underscores only (widget / dataset / page names)."""
    return re.sub(r"[^a-zA-Z0-9_]", "_", s).strip("_")[:60] or "unnamed"


def _strings(value: object) -> list[str]:
    return (
        [str(v) for v in value if isinstance(v, str) and v]
        if isinstance(value, list)
        else []
    )


def _quote_dotted(name: str) -> str:
    return ".".join("`" + p.replace("`", "``") + "`" for p in name.split("."))


def _sql_for(view: str, dims: list[str], measures: list[str], where: str = "") -> str:
    cols = [f"`{d.replace('`', '``')}`" for d in dims]
    cols += [
        f"MEASURE(`{m.replace('`', '``')}`) AS `{m.replace('`', '``')}`"
        for m in measures
    ]
    sql = f"SELECT {', '.join(cols)} FROM {_quote_dotted(view)}"  # names back-quoted, gated below — nosemgrep: tmp.databricks.sql-injection.fstring-select
    if where:
        sql += f" WHERE {where}"
    return sql + " GROUP BY ALL" if dims else sql


class _Grid:
    """Shelf packing on the 6-column canvas: rows are as tall as their tallest widget."""

    def __init__(self) -> None:
        self.x = self.y = self.row_height = 0

    def place(self, width: int, height: int) -> dict[str, int]:
        if self.x + width > _COLUMNS:
            self.x, self.y, self.row_height = 0, self.y + self.row_height, 0
        pos = {"x": self.x, "y": self.y, "width": width, "height": height}
        self.x += width
        self.row_height = max(self.row_height, height)
        return pos

    def new_row(self) -> None:
        if self.x:
            self.x, self.y, self.row_height = 0, self.y + self.row_height, 0


def _outcome(
    m: Mapping[str, object], status: str, widget: str = "", note: str = ""
) -> Outcome:
    return {
        "visual_id": str(m.get("visual_id") or ""),
        "page": str(m.get("page_name") or "Default"),
        "visual_type": str(m.get("visual_type") or ""),
        "status": status,
        "widget": widget,
        "note": note,
    }


class _Datasets:
    def __init__(self, mode: str) -> None:
        self.mode = mode
        self.items: list[dict[str, object]] = []
        self.by_view: dict[str, str] = {}

    def _name(self, base: str) -> str:
        name, n, taken = safe_name(base), 1, {str(d["name"]) for d in self.items}
        candidate = name
        while candidate in taken:
            candidate, n = f"{name}_{n}", n + 1
        return candidate

    def for_view(self, view: str) -> str:
        if view not in self.by_view:
            name = self._name(f"ds_{view.split('.')[-1]}")
            self.by_view[view] = name
            self.items.append(
                {
                    "name": name,
                    "displayName": label(view.split(".")[-1]),
                    "asset_name": view,
                }
            )
        return self.by_view[view]

    def for_visual(
        self,
        view: str,
        visual_id: str,
        dims: list[str],
        measures: list[str],
        where: str = "",
    ) -> str:
        """A SQL dataset grouped as the visual is; ``where`` filters the metric view first."""
        sql = _sql_for(view, dims, measures, where)
        if not is_read_only_select(sql):
            return ""
        name = self._name(f"ds_{view.split('.')[-1]}_{visual_id}")
        self.items.append(
            {
                "name": name,
                "displayName": label(f"{view.split('.')[-1]} {visual_id}"),
                "query": sql,
            }
        )
        return name


def _widget_for(
    m: Mapping[str, object],
    datasets: _Datasets,
    grid: _Grid,
    *,
    where: str | None = None,
    tag: str = "",
    filtered_views: frozenset[str] | None = None,
) -> tuple[dict[str, object] | None, Outcome, str]:
    """The widget of one mapped visual. With ``where`` (a predicate on the view's dimensions) the
    widget reads its own filtered SQL dataset whatever the dashboard's mode; ``tag`` keeps the
    names of such a copy apart from the original's.

    A visual with ``fact_row_dimension`` (``calendar_rows_filter``) gets ``<it> = 1`` added to
    ``where``, on a SQL dataset: always in SQL mode or with a ``where``; in metric-view mode only
    when no page filter reaches its view (``filtered_views``; None: assume one does), since a
    widget on its own SQL dataset is not filtered by the page's filter widgets."""
    view = str(m.get("ucmv_view") or "")
    fact_note = ""
    fact_dim = str(m.get("fact_row_dimension") or "")
    if fact_dim:
        own = where is not None or datasets.mode == SQL
        if own or (filtered_views is not None and view not in filtered_views):
            clause = f"{quote(fact_dim)} = 1"
            where = f"({where}) AND {clause}" if where else clause
            fact_note = calendar_rows_filter.FILTERED
        else:
            fact_note = calendar_rows_filter.NOT_FILTERED
    mode = datasets.mode if where is None else SQL
    rule = rule_for(str(m.get("visual_type") or ""))
    if rule.status in ("decorative", "unsupported"):
        return None, _outcome(m, rule.status, note=rule.note), ""
    if not view:
        return None, _outcome(m, "unmapped", note="no metric view matched"), ""
    dims, measures = _strings(m.get("dimensions")), _strings(m.get("measures"))
    measure_formats = m.get("measure_formats")
    fields = VisualFields(
        dims,
        measures,
        mode,
        formats=measure_formats if isinstance(measure_formats, dict) else {},
    )
    query_fields = fields.query_fields()
    title = str(
        m.get("chart_title") or f"{m.get('page_name', '')} - {m.get('visual_type', '')}"
    )
    spec, status, note = build_spec(
        fields, rule, title, shown=m.get("title_shown") is not False
    )
    if not spec:
        return None, _outcome(m, status, note=note), ""
    if mode == METRIC_VIEW:
        ds = datasets.for_view(view)
    else:
        ds = datasets.for_visual(
            view, f"{tag}{m.get('visual_id') or ''}", dims, measures, where or ""
        )
        if not ds:
            return (
                None,
                _outcome(
                    m, "unmapped", note="dataset SQL refused by the read-only check"
                ),
                "",
            )
    widget_type = str(spec["widgetType"])
    widget = {
        "name": safe_name(
            f"w_{tag}{m.get('visual_id') or m.get('page_name', '')}_{widget_type}"
        ),
        "queries": [
            {
                "name": "main_query",
                "query": {
                    "datasetName": ds,
                    "fields": query_fields,
                    "disaggregated": False,
                },
            }
        ],
        "spec": spec,
    }
    layout = {"widget": widget, "position": grid.place(*widget_size(widget_type))}
    note = "; ".join(n for n in (note, fact_note) if n)
    return layout, _outcome(m, status, widget_type, note), ds


def _filters_for_page(
    page: str,
    slicers: Iterable[Mapping[str, object]],
    page_views: Mapping[str, str],
    mode: str,
    grid: _Grid,
    seen: set[str],
    tag: str = "",
) -> tuple[list[dict[str, object]], list[Outcome]]:
    """Filter widgets of ``page``; ``seen`` holds the dimensions that already have one.
    ``tag`` keeps the widget names of a copy of the page apart from the original's."""
    layout: list[dict[str, object]] = []
    outcomes: list[Outcome] = []
    for slicer in slicers:
        if str(slicer.get("page_name") or "Default") != page:
            continue
        for entry in slicer_fields(slicer):
            column, dim = (
                str(entry.get("column") or ""),
                str(entry.get("dimension") or ""),
            )
            base = {**slicer, "visual_type": str(slicer.get("visual_type") or "slicer")}
            if not dim:
                outcomes.append(
                    _outcome(
                        base,
                        "unmapped",
                        note=f"slicer column {column!r}: no metric view dimension",
                    )
                )
                continue
            datasets = sorted(
                {
                    ds
                    for view, ds in page_views.items()
                    if view in _strings(entry.get("views"))
                }
            )
            if mode != METRIC_VIEW:
                outcomes.append(
                    _outcome(
                        base,
                        "unmapped",
                        note=f"filter on {dim!r} needs metric-view datasets",
                    )
                )
            elif not datasets:
                outcomes.append(
                    _outcome(
                        base,
                        "unmapped",
                        note=f"no widget on this page reads a view with {dim!r}",
                    )
                )
            elif dim not in seen:
                seen.add(dim)
                name = safe_name(f"f_{tag}{page}_{dim}")
                widget = filter_widget(name, dim, datasets)
                layout.append({"widget": widget, "position": grid.place(*_FILTER_SIZE)})
                spec = widget["spec"]
                kind = str(spec["widgetType"]) if isinstance(spec, dict) else "filter"
                outcomes.append(
                    _outcome(
                        base,
                        "filter",
                        kind,
                        f"filters {len(datasets)} dataset(s) on {dim!r}",
                    )
                )
    return layout, outcomes


def _views_filtered(
    page: str, slicers: Iterable[Mapping[str, object]]
) -> frozenset[str]:
    """The views a filter widget of ``page`` can reach (every slicer field with a dimension)."""
    views: set[str] = set()
    for slicer in slicers:
        if str(slicer.get("page_name") or "Default") != page:
            continue
        for entry in slicer_fields(slicer):
            if entry.get("dimension"):
                views.update(_strings(entry.get("views")))
    return frozenset(views)


@dataclass
class Built:
    """A built dashboard with the parts later steps add to."""

    datasets: _Datasets
    pages: list[dict[str, object]] = field(default_factory=list)
    outcomes: list[Outcome] = field(default_factory=list)
    #: Outcomes of ``extra_filters`` (same shape as a slicer's).
    extra_outcomes: list[Outcome] = field(default_factory=list)
    #: Page display name -> the mapped visuals on it.
    visuals: dict[str, list[Mapping[str, object]]] = field(default_factory=dict)

    @property
    def dashboard(self) -> Dashboard:
        return {"pages": self.pages, "datasets": self.datasets.items}


def build_pages(
    mappings: list[Mapping[str, object]],
    slicers: list[Mapping[str, object]] | None = None,
    *,
    dataset_mode: str = METRIC_VIEW,
    extra_filters: list[Mapping[str, object]] | None = None,
) -> Built:
    mode = dataset_mode if dataset_mode in (METRIC_VIEW, SQL) else METRIC_VIEW
    built = Built(_Datasets(mode))
    datasets = built.datasets
    for m in mappings:
        built.visuals.setdefault(str(m.get("page_name") or "Default"), []).append(m)
    for page, visuals in built.visuals.items():
        views = {str(m.get("ucmv_view")) for m in visuals if m.get("ucmv_view")}
        page_views = (
            {v: datasets.for_view(v) for v in sorted(views)}
            if mode == METRIC_VIEW
            else {}
        )
        grid = _Grid()
        seen: set[str] = set()
        layout, filter_outcomes = _filters_for_page(
            page, slicers or [], page_views, mode, grid, seen
        )
        built.outcomes += filter_outcomes
        extra_layout, extra_outcomes = _filters_for_page(
            page, extra_filters or [], page_views, mode, grid, seen
        )
        layout += extra_layout
        built.extra_outcomes += extra_outcomes
        grid.new_row()
        reached = _views_filtered(page, [*(slicers or []), *(extra_filters or [])])
        for m in visuals:
            entry, outcome, _ = _widget_for(m, datasets, grid, filtered_views=reached)
            built.outcomes.append(outcome)
            if entry:
                layout.append(entry)
        if layout:
            built.pages.append(
                {
                    "name": safe_name(f"page_{page}"),
                    "displayName": page,
                    "pageType": "PAGE_TYPE_CANVAS",
                    "layout": layout,
                }
            )
    return built


def build_dashboard(
    mappings: list[Mapping[str, object]],
    slicers: list[Mapping[str, object]] | None = None,
    *,
    dataset_mode: str = METRIC_VIEW,
) -> tuple[Dashboard, list[Outcome]]:
    built = build_pages(mappings, slicers, dataset_mode=dataset_mode)
    return built.dashboard, built.outcomes


def dashboard_counts(dashboard: Dashboard) -> tuple[int, int, int]:
    """``(pages, widgets, datasets)``."""
    pages = dashboard.get("pages", [])
    widgets = 0
    for page in pages:
        layout = page.get("layout")
        widgets += len(layout) if isinstance(layout, list) else 0
    return len(pages), widgets, len(dashboard.get("datasets", []))


def coverage(outcomes: list[Outcome]) -> dict[str, object]:
    counts: dict[str, int] = {}
    for o in outcomes:
        counts[o["status"]] = counts.get(o["status"], 0) + 1
    in_scope = sum(n for s, n in counts.items() if s not in _NOT_COUNTED)
    migrated = sum(n for s, n in counts.items() if s in _MIGRATED)
    return {
        "total": len(outcomes),
        "by_status": dict(sorted(counts.items())),
        "migrated_pct": round(100 * migrated / in_scope, 1) if in_scope else 0.0,
    }
