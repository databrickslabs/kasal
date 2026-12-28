"""Event, span and tracer builders shared by the OTelEventBridge suites."""

from types import SimpleNamespace
from unittest.mock import MagicMock


def make_event(**attrs):
    """Create a SimpleNamespace event object with only the given attributes.

    Unlike MagicMock, SimpleNamespace returns AttributeError for missing attrs,
    which matches getattr(obj, name, None) semantics correctly because getattr
    will return the default None when the attribute is absent.
    """
    return SimpleNamespace(**attrs)


def make_span():
    """Create a MagicMock span that records set_attribute / set_status calls."""
    span = MagicMock()
    span.set_attribute = MagicMock()
    span.set_status = MagicMock()
    return span


def make_tracer(span=None):
    """Create a mock tracer whose start_as_current_span context manager yields span."""
    if span is None:
        span = make_span()
    tracer = MagicMock()
    cm = MagicMock()
    cm.__enter__ = MagicMock(return_value=span)
    cm.__exit__ = MagicMock(return_value=False)
    tracer.start_as_current_span.return_value = cm
    return tracer, span
