"""Mock span builders shared by the KasalDBSpanExporter suites."""

from types import SimpleNamespace
from unittest.mock import MagicMock


def make_span_context(span_id=1, trace_id=2):
    """Create a mock span context with span_id and trace_id."""
    ctx = SimpleNamespace(span_id=span_id, trace_id=trace_id)
    return ctx


def make_status(status_code_name="OK"):
    """Create a mock status object with a status_code that has a .name attr."""
    code = SimpleNamespace(name=status_code_name)
    return SimpleNamespace(status_code=code)


#: Fields of the mock ReadableSpan; times are in nanoseconds.
SPAN_DEFAULTS = {
    "name": "test.span",
    "attributes": None,
    "span_id": 1,
    "trace_id": 2,
    "parent_span_id": None,
    "status_code_name": "OK",
    "start_time": 1000000000,
    "end_time": 2000000000,
    "has_status": True,
}


def make_readable_span(**fields):
    """Build a mock ReadableSpan; keyword arguments override ``_SPAN_DEFAULTS``.

    ``parent_span_id`` gives the span a parent with that id; ``has_status=False``
    leaves ``span.status`` None; ``attributes=None`` means no attributes.
    """
    unknown = sorted(set(fields) - set(SPAN_DEFAULTS))
    if unknown:
        raise TypeError(f"not a span field: {unknown}")
    values = {**SPAN_DEFAULTS, **fields}
    parent_span_id = values["parent_span_id"]
    span = MagicMock()
    span.name = values["name"]
    span.attributes = values["attributes"]
    span.context = make_span_context(
        span_id=values["span_id"], trace_id=values["trace_id"]
    )
    span.parent = SimpleNamespace(span_id=parent_span_id) if parent_span_id else None
    span.status = (
        make_status(values["status_code_name"]) if values["has_status"] else None
    )
    span.start_time = values["start_time"]
    span.end_time = values["end_time"]
    return span
