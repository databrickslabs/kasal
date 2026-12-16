"""Which crew an event belongs to, for the ``kasal.extra.crew_name`` attribute.

Only crew lifecycle events carry ``crew_name``; task, agent, LLM, tool and
memory events do not. The bridge used to keep ONE "current crew" and overwrite
it from any event that named a crew, so in a flow whose first crew's
``crew_completed`` arrived after the second crew's ``crew_started``, every
later event of crew 2 was stamped with crew 1's name and the per-crew node
states counted crew 2's work under crew 1.

The bus already records causality per context (``parent_event_id`` /
``started_event_id``, from a contextvar scope stack, so concurrent crews do
not cross-link). An event therefore belongs to the crew its causal parent
belongs to. This walks that one hop per event (the parent was emitted, and
handled synchronously, before its child) and keeps the most recently STARTED
crew only as the last resort for an event with no known parent.
"""

from collections import OrderedDict
from typing import Optional

_CREW_STARTED = "crew_started"


class CrewAttribution:
    """Resolve and remember the crew of each event this bridge has seen."""

    def __init__(self, max_tracked: int = 4096) -> None:
        self._max_tracked = max_tracked
        self._by_event: "OrderedDict[str, str]" = OrderedDict()
        self._last_started: Optional[str] = None

    def observe(self, event: object, event_type: str) -> Optional[str]:
        """The crew ``event`` belongs to (None outside any crew); remembered."""
        own = getattr(event, "crew_name", None)
        crew_name: Optional[str] = str(own) if own else self._from_parent(event)
        if event_type == _CREW_STARTED and own:
            self._last_started = str(own)
        if crew_name is None:
            crew_name = self._last_started
        event_id = getattr(event, "event_id", None)
        if crew_name and isinstance(event_id, str) and event_id:
            self._by_event[event_id] = crew_name
            while len(self._by_event) > self._max_tracked:
                self._by_event.popitem(last=False)
        return crew_name

    def _from_parent(self, event: object) -> Optional[str]:
        for attr in ("parent_event_id", "started_event_id"):
            parent_id = getattr(event, attr, None)
            if isinstance(parent_id, str) and parent_id in self._by_event:
                return self._by_event[parent_id]
        return None
