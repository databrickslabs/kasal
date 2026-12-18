"""An external caller's arguments, fitted to the ``{placeholders}`` of the crew they run.

An A2A message carries one free text, sent as ``{"request": text}``, and so does an MCP
call to a publication without a declared input schema. A crew whose task reads
``{question}`` instead then failed at kickoff, about ten seconds in, on "Template
variable 'question' not found": the caller held a task id for a run that could never
work.

Two rules, applied before the run exists:

- a ``request`` the crew does not read, while exactly one placeholder has no value, IS
  that placeholder's value (the one reading a free-text call can have);
- any placeholder still without a value is a ``BadRequestError`` naming them (400 over
  A2A and REST, a client error over MCP), instead of a run that fails at kickoff.
"""

import re
from typing import Dict, Iterable, List, Mapping

from src.core.exceptions import BadRequestError

#: The placeholder syntax the engines interpolate (CrewAI's: letters, digits, ``_``,
#: ``-``, not starting with a digit).
_PLACEHOLDER = re.compile(r"\{([A-Za-z_][A-Za-z0-9_\-]*)\}")

#: The texts the engines interpolate, per agent and per task.
_AGENT_FIELDS = ("role", "goal", "backstory")
_TASK_FIELDS = ("description", "expected_output", "output_file")

#: The free-text argument of A2A messages and of the default MCP tool schema.
FREE_TEXT_KEY = "request"


def crew_placeholders(
    agents_yaml: Mapping[str, Mapping[str, object]],
    tasks_yaml: Mapping[str, Mapping[str, object]],
) -> List[str]:
    """Every placeholder the crew's agents and tasks read, in first-seen order."""
    names: Dict[str, None] = {}
    for entries, fields in ((agents_yaml, _AGENT_FIELDS), (tasks_yaml, _TASK_FIELDS)):
        for entry in (entries or {}).values():
            for text in _texts(entry, fields):
                for match in _PLACEHOLDER.finditer(text):
                    names.setdefault(match.group(1), None)
    return list(names)


def _texts(entry: Mapping[str, object], fields: Iterable[str]) -> Iterable[str]:
    if not isinstance(entry, Mapping):
        return []
    values = [entry.get(f) for f in fields]
    return [v for v in values if isinstance(v, str)]


def fit_inputs(
    name: str, inputs: Mapping[str, object], placeholders: List[str]
) -> Dict[str, object]:
    """``inputs`` with a free-text ``request`` moved to the crew's one open placeholder.

    Raises ``BadRequestError`` when a placeholder is left without a value.
    """
    fitted = dict(inputs)
    missing = [p for p in placeholders if p not in fitted]
    request = fitted.get(FREE_TEXT_KEY)
    if (
        len(missing) == 1
        and FREE_TEXT_KEY not in placeholders
        and isinstance(request, str)
        and request.strip()
    ):
        fitted[missing[0]] = fitted.pop(FREE_TEXT_KEY)
        missing = []
    if missing:
        raise BadRequestError(
            f"{name!r} needs a value for {', '.join(repr(m) for m in missing)}, read "
            f"by its agents or tasks. A single free-text request fills a crew with "
            f"one such input; this one has {len(placeholders)} "
            f"({', '.join(placeholders)}). Pass each as a named argument."
        )
    return fitted
