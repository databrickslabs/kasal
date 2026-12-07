"""Lakeview filter widgets from Power BI slicers.

A slicer column becomes one filter widget per page. It filters every widget on the page whose
dataset has the matching metric view dimension: the widget gets one query per dataset, and the
encoding binds the field of each query. Date-like dimensions get a date range picker, the rest a
multi-select. Filters need metric-view datasets; on a SQL dataset grouped per visual a filter
would re-aggregate measures, so the SQL mode reports them instead of building them.

A filter can carry a default value (``preset_filter_widget``): a bookmark's selection becomes
the default of the filters on the bookmark's page.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence

from .widgets import label, quote

_DATE = re.compile(r"(?:^|_)(?:date|datum|day|timestamp|dt)(?:$|_)", re.I)


def is_date_field(name: str) -> bool:
    return bool(_DATE.search(name))


def _filter(
    widget_name: str,
    bindings: Sequence[tuple[str, str]],
    widget_type: str,
    title: str,
) -> dict[str, object]:
    """A filter widget over ``bindings``: ``(dataset, dimension)``, one query per dataset."""
    queries = [
        {
            "name": f"{widget_name}_{ds}",
            "query": {
                "datasetName": ds,
                "fields": [{"name": dimension, "expression": quote(dimension)}],
                "disaggregated": False,
            },
        }
        for ds, dimension in bindings
    ]
    fields = [
        {
            "fieldName": dimension,
            "displayName": label(dimension),
            "queryName": q["name"],
        }
        for q, (_, dimension) in zip(queries, bindings, strict=True)
    ]
    return {
        "name": widget_name,
        "queries": queries,
        "spec": {
            "version": 2,
            "widgetType": widget_type,
            "encodings": {"fields": fields},
            "frame": {"showTitle": True, "title": label(title)},
        },
    }


def filter_widget(
    widget_name: str, dimension: str, datasets: list[str]
) -> dict[str, object]:
    widget_type = (
        "filter-date-range-picker"
        if is_date_field(dimension)
        else "filter-multi-select"
    )
    return _filter(
        widget_name, [(ds, dimension) for ds in datasets], widget_type, dimension
    )


def default_values(values: Sequence[str]) -> dict[str, object]:
    """The ``selection`` of a filter widget whose default is ``values`` (text values).

    The shape is the one the dashboard editor writes when a default value is set on a
    single- or multi-value filter ("Set default filter values" in "Use dashboard filters");
    it was read from dashboard files exported from the editor, the documentation does not
    print it.
    """
    chosen = [{"value": value} for value in values]
    return {"defaultSelection": {"values": {"dataType": "STRING", "values": chosen}}}


def preset_filter_widget(
    widget_name: str, bindings: Sequence[tuple[str, str]], values: Sequence[str]
) -> dict[str, object]:
    """A multi-select filter over ``bindings`` (``(dataset, dimension)``) whose default
    value is ``values``. The reader can change it; a reload brings the default back."""
    widget = _filter(widget_name, bindings, "filter-multi-select", bindings[0][1])
    spec = widget["spec"]
    if isinstance(spec, dict):
        spec["selection"] = default_values(values)
    return widget


def slicer_fields(slicer: Mapping[str, object]) -> list[dict[str, object]]:
    """The resolved ``{column, dimension, views}`` entries of a mapper slicer."""
    entries = slicer.get("fields")
    if not isinstance(entries, list):
        return []
    return [entry for entry in entries if isinstance(entry, dict)]
