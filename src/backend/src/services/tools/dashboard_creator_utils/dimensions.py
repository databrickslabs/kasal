"""The metric view dimensions the dashboard creator knows, per view.

Three sources, all from the mapper output: the dimensions of the mapped visuals, the
resolved slicer columns, and ``view_dimensions`` (every dimension of each deployed metric
view). The last one is what lets a bookmark filter or a drill-through field on a column no
visual shows still find its dimension.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field

from .pbi_filters import Column
from .report_items import norm


@dataclass
class Dimensions:
    by_view: dict[str, dict[str, str]] = field(default_factory=dict)

    @classmethod
    def of(
        cls,
        mappings: list[Mapping[str, object]],
        slicers: list[Mapping[str, object]],
        view_dimensions: Mapping[str, object] | None = None,
    ) -> Dimensions:
        index = cls()
        for m in mappings:
            dims = m.get("dimensions")
            for dim in dims if isinstance(dims, list) else []:
                index._add(str(m.get("ucmv_view") or ""), str(dim), str(dim))
        for slicer in slicers:
            entries = slicer.get("fields")
            for entry in entries if isinstance(entries, list) else []:
                if not isinstance(entry, Mapping) or not entry.get("dimension"):
                    continue
                dim, column = str(entry["dimension"]), str(entry.get("column") or "")
                views = entry.get("views")
                for view in views if isinstance(views, list) else []:
                    index._add(str(view), dim, dim)
                    index._add(str(view), column.split(".")[-1], dim)
        for view, dims in (view_dimensions or {}).items():
            for dim in dims if isinstance(dims, list) else []:
                if isinstance(dim, str):
                    index._add(str(view), dim, dim)
        return index

    def _add(self, view: str, name: str, dimension: str) -> None:
        if view and name:
            self.by_view.setdefault(view, {}).setdefault(norm(name), dimension)

    def resolve(self, view: str, column: Column) -> str | None:
        known = self.by_view.get(view, {})
        keys = (norm(column.name), norm(f"{column.table}_{column.name}"))
        return next((known[k] for k in keys if k in known), None)

    def views_by_dimension(
        self, column: Column, views: list[str]
    ) -> dict[str, list[str]]:
        found: dict[str, list[str]] = {}
        for view in views:
            dim = self.resolve(view, column)
            if dim:
                found.setdefault(dim, []).append(view)
        return found
