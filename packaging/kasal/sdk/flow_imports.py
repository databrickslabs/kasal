"""Saving a flow file so that it points at crews of this installation.

A flow file names its crews and their tasks by the ids of the installation it
was drawn in. The UI saves such a file as it is, which leaves it pointing at
crews that are not there: the server then skips each step whose crew or task
it cannot find, with a warning in its log and no error. This import replaces
every crew and task id in the file with the id of the imported crew
(``kasal.sdk.imports``) or task that stands for it, and fails by name when one
is missing.

A crew is matched by the id in its own file first, then by name; a task by its
id, then by name, and a crew with a single task needs neither.

The places a flow names a crew or a task, all of which are followed:

- a crew node, a starting point, a listener, an action: ``crewId`` (with
  ``taskId``, or the tasks under ``allTasks`` / ``selectedTasks`` / ``tasks``);
- a router: ``listenToCrewId``, and under ``routes`` one list of
  ``{crewId, id}`` task entries per route (the server loads each by that id);
- an edge or a listener: ``listenToTaskIds`` / ``targetTaskIds``, bare task ids
  with no crew beside them. Such an id is looked up in every imported crew.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Any, Iterator, Mapping, Sequence

from kasal.sdk.client import (
    ExistsError,
    ImportedCrew,
    KasalClient,
    KasalError,
    _id_of,
    _rows,
)
from kasal.sdk.imports import named

if TYPE_CHECKING:
    from kasal.sdk.definitions import Definition

# Keys whose values are canvas ids built around crew ids (``crew-<id>-2``, or
# two of them in one edge or action id).
_ID_KEYS = frozenset({"id", "source", "target", "listenTo"})


def _bare(node_id: str, prefix: str) -> str:
    """A node id without its ``task-`` prefix."""
    return node_id[len(prefix) :] if node_id.startswith(prefix) else node_id


def _walk(value: Any) -> Iterator[dict[str, Any]]:
    """Every dict inside a JSON value, depth first."""
    if isinstance(value, dict):
        yield value
        for item in value.values():
            yield from _walk(item)
    elif isinstance(value, list):
        for item in value:
            yield from _walk(item)


# Keys that hold bare task ids, with no crew named beside them.
_TASK_ID_LISTS = ("listenToTaskIds", "targetTaskIds")


class _FlowReferences:
    """What a flow file says about the crews and tasks it points at."""

    def __init__(self, flow: Mapping[str, Any]) -> None:
        self.crew_names: dict[str, str] = {}  # crew id in the file -> crew name
        self.task_names: dict[str, str] = {}  # task id in the file -> task name
        self.task_crew: dict[str, str] = {}  # task id in the file -> its crew's id
        self.loose_tasks: list[str] = []  # task ids named without a crew
        for item in _walk(flow):
            self._router(item)
            for key in _TASK_ID_LISTS:
                for task_id in item.get(key) or []:
                    if isinstance(task_id, str) and task_id not in self.loose_tasks:
                        self.loose_tasks.append(task_id)
            crew_id = item.get("crewId")
            if not crew_id:
                continue
            crew_id = str(crew_id)
            self._crew(crew_id, item.get("crewName") or item.get("label"))
            if item.get("taskId"):
                self._task(str(item["taskId"]), item.get("taskName"), crew_id)
            for key in ("allTasks", "selectedTasks", "tasks"):
                for task in item.get(key) or []:
                    if isinstance(task, dict) and task.get("id"):
                        self._task(str(task["id"]), task.get("name"), crew_id)

    def _router(self, item: Mapping[str, Any]) -> None:
        """A router's crew, and the ``{crewId, id}`` task entries of its routes."""
        if item.get("listenToCrewId"):
            self._crew(str(item["listenToCrewId"]), item.get("listenToCrewName"))
        routes = item.get("routes")
        if not isinstance(routes, Mapping):
            return
        for entries in routes.values():
            for entry in entries if isinstance(entries, list) else [entries]:
                if (
                    isinstance(entry, Mapping)
                    and entry.get("crewId")
                    and entry.get("id")
                ):
                    self._task(
                        str(entry["id"]), entry.get("name"), str(entry["crewId"])
                    )

    def _crew(self, crew_id: str, name: Any) -> None:
        if name or crew_id not in self.crew_names:
            self.crew_names[crew_id] = str(name or self.crew_names.get(crew_id) or "")

    def _task(self, task_id: str, name: Any, crew_id: str) -> None:
        self.task_crew.setdefault(task_id, crew_id)
        if name:
            self.task_names.setdefault(task_id, str(name))


def _crew_map(
    refs: _FlowReferences, crews: Sequence[ImportedCrew]
) -> dict[str, ImportedCrew]:
    """Each crew id in the flow file -> the imported crew it stands for.

    The file's id is tried first, then the crew's name: a flow drawn in one
    installation and crews exported from another share nothing but the name.
    """
    by_source = {crew.source_id: crew for crew in crews if crew.source_id}
    by_name = {crew.name: crew for crew in crews}
    mapping: dict[str, ImportedCrew] = {}
    for crew_id, crew_name in refs.crew_names.items():
        found = by_source.get(crew_id) or by_name.get(crew_name)
        if found is None:
            known = ", ".join(sorted(repr(crew.name) for crew in crews)) or "none"
            raise KasalError(
                None,
                f"the flow uses crew {crew_id!r} ({crew_name or 'no name'}), "
                f"which is not among the imported crews ({known})",
            )
        mapping[crew_id] = found
    return mapping


def _task_map(
    refs: _FlowReferences,
    crews: Mapping[str, ImportedCrew],
    imported: Sequence[ImportedCrew],
) -> dict[str, str]:
    """Each task id in the flow file -> the id of the imported task row.

    ``crews`` are the crews the flow names, by the id it names them with;
    ``imported`` is every crew handed to the import, where a task id that
    stands alone is looked up.
    """
    mapping: dict[str, str] = {}
    for task_id, crew_id in refs.task_crew.items():
        crew = crews[crew_id]
        new_id = (
            crew.task_ids.get(task_id)
            or crew.task_ids.get(_bare(task_id, "task-"))
            or crew.task_names.get(refs.task_names.get(task_id, ""))
        )
        if new_id is None and len(set(crew.task_ids.values())) == 1:
            # the crew has one task: it is that one
            new_id = next(iter(crew.task_ids.values()))
        if new_id is None:
            raise KasalError(
                None,
                f"the flow uses task {task_id!r} "
                f"({refs.task_names.get(task_id) or 'no name'}) of crew {crew.name!r}, "
                "which has no task with that id or name",
            )
        mapping[task_id] = new_id
    for task_id in refs.loose_tasks:
        if task_id not in mapping:
            mapping[task_id] = _loose_task(task_id, imported)
    return mapping


def _loose_task(task_id: str, crews: Sequence[ImportedCrew]) -> str:
    """The imported row of a task id the flow names without saying its crew.

    An id left as it is would point at nothing in this installation, and the
    server skips such a step without an error, so an id that no imported crew
    has, or that two of them have, is refused.
    """
    found = {
        new_id
        for crew in crews
        for new_id in (
            crew.task_ids.get(task_id),
            crew.task_ids.get(_bare(task_id, "task-")),
        )
        if new_id
    }
    if len(found) == 1:
        return next(iter(found))
    names = ", ".join(sorted({repr(crew.name) for crew in crews})) or "none"
    reason = "no task with that id" if not found else "more than one task with that id"
    raise KasalError(
        None,
        f"the flow listens to or targets task {task_id!r}, and the imported crews "
        f"({names}) have {reason}",
    )


def _repointed(
    value: Any, crew_ids: Mapping[str, str], task_ids: Mapping[str, str]
) -> Any:
    """A copy of ``value`` with every crew and task id replaced by its new id.

    A string that IS an id is replaced wherever it stands. Canvas ids are built
    around those ids (``crew-<crew id>-2``; an edge id holds two crew ids, an
    action id two crew ids and a task id), so under the keys that hold canvas
    ids every crew and task id inside the string is replaced, in one pass, so
    a new id is never taken for an old one. Nodes and the edges that name them
    go through the same rule and stay consistent.
    """
    known = {**crew_ids, **task_ids}
    inside = (
        re.compile(
            "|".join(re.escape(old) for old in sorted(known, key=len, reverse=True))
        )
        if known
        else None
    )

    def string(text: str, key: str | None) -> str:
        if text in task_ids:
            return task_ids[text]
        if text in crew_ids:
            return crew_ids[text]
        if key in _ID_KEYS and inside is not None:
            return inside.sub(lambda match: known[match.group(0)], text)
        return text

    def visit(item: Any, key: str | None) -> Any:
        if isinstance(item, str):
            return string(item, key)
        if isinstance(item, list):
            return [visit(entry, key) for entry in item]
        if isinstance(item, dict):
            return {k: visit(v, k) for k, v in item.items()}
        return item

    return visit(value, None)


async def import_flow(
    client: KasalClient,
    defn: "Definition",
    crews: Sequence[ImportedCrew],
    *,
    replace: bool = True,
) -> str:
    """Save the flow pointed at the imported crews; update a flow of the same name.

    Raises:
        ExistsError: a flow of this name exists and ``replace`` is False
            (nothing is changed).
        KasalError: the flow names a crew or task that is not among ``crews``,
            or the server refused a call.
    """
    raw = defn.raw
    name = str(raw.get("name") or defn.name or "").strip()
    if not name:
        raise KasalError(None, "the flow definition has no name")
    flow_config = raw.get("flow_config") or raw.get("flowConfig") or {}
    source = {
        "nodes": raw.get("nodes") or [],
        "edges": raw.get("edges") or [],
        "c": flow_config,
    }

    refs = _FlowReferences(source)
    crew_map = _crew_map(refs, crews)
    crew_ids = {old: crew.crew_id for old, crew in crew_map.items()}
    pointed = _repointed(source, crew_ids, _task_map(refs, crew_map, crews))

    body: dict[str, Any] = {
        "name": name,
        "nodes": pointed["nodes"],
        "edges": pointed["edges"],
        "flow_config": pointed["c"],
    }
    existing = _rows(await client.request("GET", "/flows"), "flows")
    previous = named(existing, name, "flow")
    if previous is not None:
        if not replace:
            raise ExistsError("flow", name, str(previous.get("id")))
        flow_id = _id_of(previous, "flow")
        saved = await client.request("PUT", f"/flows/{flow_id}", json=body)
        return _id_of(saved or previous, "flow")
    first_crew = crew_ids.get(str(raw.get("crew_id") or "")) or next(
        iter(crew_ids.values()), None
    )
    if first_crew:
        body["crew_id"] = first_crew
    saved = await client.request("POST", "/flows", json=body)
    return _id_of(saved, "flow")
