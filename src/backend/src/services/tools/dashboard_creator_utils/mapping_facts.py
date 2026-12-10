"""What the visual mapper (tool 94) applies over the model's mappings from the report and the views.

The model picks the view, the measures and the dimensions of each visual. The rest is read, not
guessed: the visual's title from the report, the ``format`` of each measure from the deployed view,
and, for a view built with calendar rows, the dimension a widget grouped by a dimension that is not
the calendar's filters on (``calendar_rows_filter``).
"""

from __future__ import annotations

from collections.abc import Mapping

from . import calendar_rows_filter


def with_visual_facts(
    mappings: list,
    visuals: list,
    view_formats: Mapping[str, Mapping[str, object]],
    view_calendar_rows: Mapping[str, object] | None = None,
) -> list:
    """Title, measure formats and the calendar-rows filter, applied over what the model returned.

    The title is the one the author set on the visual (or Power BI's automatic one, see
    ``services/powerbi/visual_titles``); a hidden title leaves the widget without one. The model's
    ``chart_title`` is kept only when the report gives no title. Each mapping gets the ``format``
    of its measures from the deployed metric view (``measure_formats``), and
    ``fact_row_dimension`` when its widget should leave the calendar's rows out.
    """
    titles = {str(v.get("visual_id")): v for v in visuals if isinstance(v, dict)}
    out: list = []
    for m in mappings:
        if not isinstance(m, dict):
            continue
        visual = titles.get(str(m.get("visual_id")))
        if visual is not None:
            shown = visual.get("title_shown") is not False
            text = str(visual.get("title") or "")
            m["title_shown"] = shown
            if not shown:
                m["chart_title"] = ""
            elif text:
                m["chart_title"] = text
        formats = view_formats.get(str(m.get("ucmv_view") or ""), {})
        m["measure_formats"] = {
            name: formats[name] for name in (m.get("measures") or []) if name in formats
        }
        out.append(m)
    calendar_rows_filter.mark_mappings(out, view_calendar_rows or {})
    return out
