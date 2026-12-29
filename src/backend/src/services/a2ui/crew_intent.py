"""What a crew or flow says it is building — the CREW path's rich-surface signal.

``compose_surface`` decides whether a rich surface is worth composing from the
user's request. A chat turn has one; a crew has task definitions instead, and a
flow has nodes. So — exactly like the retired ``ui_emission`` did — the signal is
derived from the crew/flow text (and any user inputs). It drives both
``wants_rich_surface`` and per-deliverable guidance/theme inference.
"""

from typing import Mapping, Optional


def _strings(source: Mapping[str, object], keys: tuple[str, ...]) -> list[str]:
    """The non-empty string values of ``keys`` in ``source``, in key order."""
    found: list[str] = []
    for key in keys:
        val = source.get(key)
        if isinstance(val, str) and val:
            found.append(val)
    return found


def _dicts(value: object) -> list[dict[str, object]]:
    """The dict items of a list (a crew's tasks, a flow's nodes); none otherwise."""
    if not isinstance(value, (list, tuple)):
        return []
    return [item for item in value if isinstance(item, dict)]


def crew_intent_text(
    config: Optional[Mapping[str, object]],
    inputs: Optional[Mapping[str, object]] = None,
) -> str:
    """Synthesize the rich-surface intent signal for the CREW path.

    ``compose_surface`` keys its "is a rich surface worth composing?" decision off
    the user's request (``query``). A crew has task definitions instead of a chat
    turn, so — exactly like the retired ``ui_emission`` did — we derive the signal
    from the crew/task text (and any user inputs). This drives both
    ``wants_rich_surface`` and per-deliverable guidance/theme inference.
    """
    cfg = config or {}
    # ``run_name`` is what a FLOW config carries — it has no crew_name/name and
    # no `tasks` list, so without this a flow's signal was whatever happened to
    # be in `inputs`, and the composer declined to build anything.
    # ``user_message`` first: infer_deliverable is first-keyword-wins, and what
    # the person asked for outranks what the flow calls itself.
    parts = _strings(
        cfg, ("user_message", "crew_name", "name", "description", "run_name")
    )
    for task in _dicts(cfg.get("tasks")):
        parts.extend(_strings(task, ("description", "expected_output", "name")))
    parts.extend(_flow_node_text(cfg))
    parts.extend(val for val in (inputs or {}).values() if isinstance(val, str) and val)
    return "  ".join(parts)


def _flow_node_text(cfg: Mapping[str, object]) -> list[str]:
    """What a FLOW says about itself: its crew nodes and their task text.

    A flow's shape is nodes + edges, not a crew's tasks list, so the crew
    extraction above finds nothing in one. The deliverable a flow is building is
    named in its node labels and in the referenced crews' task descriptions —
    "Create Presentation", "Mindmap" — which is exactly the signal
    ``wants_rich_surface`` needs.
    """
    parts: list[str] = []
    for node in _dicts(cfg.get("nodes")):
        data = node.get("data")
        if not isinstance(data, dict):
            continue
        parts.extend(_strings(data, ("label", "crewName")))
        for task in _dicts(data.get("allTasks")):
            parts.extend(_strings(task, ("name", "description", "expected_output")))
    return parts


def crew_purpose(config: Optional[Mapping[str, object]]) -> str:
    """A short purpose string for the composer (steers surface choice)."""
    found = _strings(config or {}, ("crew_name", "name", "description", "run_name"))
    return found[0] if found else ""
