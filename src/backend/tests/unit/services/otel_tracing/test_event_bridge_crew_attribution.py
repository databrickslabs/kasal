"""Each event's span names the crew it belongs to, not the last crew seen.

Regression: in a flow, crew 1's ``crew_completed`` arrived after crew 2's
``crew_started``. The bridge overwrote its single "current crew" from any event
carrying ``crew_name``, so crew 2's later task/LLM events were stamped with
crew 1's name and the crew-node-states counted them under crew 1.
"""

from types import SimpleNamespace
from unittest.mock import MagicMock

from src.services.otel_tracing.crew_attribution import CrewAttribution
from src.services.otel_tracing.event_bridge import OTelEventBridge


def _event(event_id, *, crew_name=None, parent=None, started=None):
    return SimpleNamespace(
        event_id=event_id,
        crew_name=crew_name,
        parent_event_id=parent,
        started_event_id=started,
    )


def _bridge_recording_crew_names():
    spans = []
    tracer = MagicMock()

    def _start(name, context=None):
        span = MagicMock()
        span.attrs = {}
        span.set_attribute.side_effect = lambda k, v: span.attrs.__setitem__(k, v)
        spans.append(span)
        cm = MagicMock()
        cm.__enter__ = MagicMock(return_value=span)
        cm.__exit__ = MagicMock(return_value=False)
        return cm

    tracer.start_as_current_span.side_effect = _start
    return OTelEventBridge(tracer=tracer, job_id="job-1"), spans


def test_crew_two_events_keep_crew_two_after_crew_one_completes():
    bridge, spans = _bridge_recording_crew_names()
    sequence = [
        ("kasal.crew.kickoff", "crew_started", _event("c1", crew_name="Crew One")),
        ("kasal.crew.kickoff", "crew_started", _event("c2", crew_name="Crew Two")),
        ("kasal.task.started", "task_started", _event("t2", parent="c2")),
        (
            "kasal.crew.complete",
            "crew_completed",
            _event("x1", crew_name="Crew One", started="c1"),
        ),
        ("kasal.llm.call", "llm_request", _event("l2", parent="t2")),
        (
            "kasal.task.completed",
            "task_completed",
            _event("t2c", started="t2", parent="c2"),
        ),
        ("kasal.task.started", "task_started", _event("t1", parent="c1")),
    ]
    for span_name, event_type, event in sequence:
        bridge._emit_span(span_name, event_type, event)

    names = [s.attrs.get("kasal.extra.crew_name") for s in spans]
    assert names == [
        "Crew One",
        "Crew Two",
        "Crew Two",
        "Crew One",
        "Crew Two",
        "Crew Two",
        "Crew One",
    ]


def test_event_without_known_parent_falls_back_to_last_started_crew():
    attribution = CrewAttribution()
    attribution.observe(_event("c1", crew_name="A"), "crew_started")
    attribution.observe(_event("c2", crew_name="B"), "crew_started")
    attribution.observe(_event("x1", crew_name="A", started="c1"), "crew_completed")
    assert attribution.observe(_event("orphan"), "llm_request") == "B"


def test_outside_any_crew_is_none():
    assert CrewAttribution().observe(_event("e1"), "flow_started") is None


def test_tracking_is_bounded():
    attribution = CrewAttribution(max_tracked=2)
    attribution.observe(_event("c1", crew_name="A"), "crew_started")
    attribution.observe(_event("a", parent="c1"), "task_started")
    attribution.observe(_event("b", parent="c1"), "task_started")
    assert len(attribution._by_event) == 2
