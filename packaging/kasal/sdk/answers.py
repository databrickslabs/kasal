"""What the server answers, as the headless package reads it.

``ImportedCrew`` is what a crew import reports back, and the helpers check that
an answer has the shape the caller needs. ``Requester`` names the one method of
the client the import modules use, so they never import ``client`` (which
imports them).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping, Protocol

from kasal.sdk.errors import KasalError


class Requester(Protocol):
    """The client method the imports call: one request to ``/api/v1<path>``.

    ``KasalClient.request`` satisfies it.
    """

    async def request(
        self,
        method: str,
        path: str,
        *,
        json: Any = None,
        params: Mapping[str, Any] | None = None,
    ) -> Any: ...


@dataclass(frozen=True)
class ImportedCrew:
    """A crew file as it now exists on the server.

    ``agent_ids`` and ``task_ids`` map every way the file names a row (the
    node id, the id without its ``agent-``/``task-`` prefix, ``data.agentId``
    / ``data.taskId``) to the id of the row that now holds it. ``task_names``
    maps a task's name to that id: a flow file often names a crew's tasks by
    ids of the installation it was drawn in, and the name is then the only link.
    """

    crew_id: str
    name: str
    agent_ids: dict[str, str]
    task_ids: dict[str, str]
    source_id: str
    task_names: dict[str, str] = field(default_factory=dict)


def _object(answer: Any, what: str) -> dict[str, Any]:
    """An answer that must be a JSON object; no answer is an empty object."""
    if answer is None:
        return {}
    if not isinstance(answer, dict):
        raise KasalError(None, f"{what}: the answer is not an object")
    return answer


def _rows(answer: Any, what: str) -> list[dict[str, Any]]:
    """An answer that must be a JSON list of objects; no answer is an empty list."""
    if answer is None:
        return []
    if not isinstance(answer, list) or not all(isinstance(row, dict) for row in answer):
        raise KasalError(None, f"{what}: the answer is not a list of objects")
    return answer


def _id_of(answer: Any, what: str) -> str:
    """The id an answer carries; an answer without one is a KasalError."""
    identifier = answer.get("id") if isinstance(answer, dict) else None
    if identifier is None or identifier == "":
        raise KasalError(None, f"{what}: the answer names no id")
    return str(identifier)
