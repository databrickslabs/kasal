"""Turning a crew file into rows of a Kasal installation.

A definition file names its agents, tasks and crews by the ids of the
installation it was exported from. None of those rows exist anywhere else, so
importing means: create the rows here, then save the definition pointed at
them. For a crew this is what the UI's Import does (``crewWithOwnRows`` in the
frontend). Flows are imported by ``kasal.sdk.flow_imports``; what a row's
request body holds is decided in ``kasal.sdk.import_rows``.

Four things go beyond the UI import, each because a headless run has no canvas
to fall back on:

- **Tool configurations travel with the row.** The run is built on the server
  from the saved rows, so an agent's and a task's ``tool_configs`` are sent
  with the row, not only left on the canvas node.
- **Task dependencies are written to the row.** The canvas expresses "task B
  reads task A" as an edge and a UI run reads the edge. The server-side build
  reads the task row's ``context``, so the edges are written there. It also
  runs tasks in the order the crew lists them, so a task is listed after the
  tasks it reads.
- **A re-import updates in place.** A crew of the same name keeps its id, and
  its agent and task rows are matched by name and updated, so their ids do not
  change. Saved flows name crews and tasks by id; rows that were deleted and
  re-created would leave every such flow pointing at nothing.
- **Names must be unique within a crew.** The server keys a run's agents and
  tasks by name.

The order of the calls
----------------------

The server has no transaction across calls, and deleting an agent deletes
every task assigned to it. The order below keeps the server consistent after
every single call, whatever the call after it does:

1. *Nothing is written* until the file is checked (names, types), the server's
   crews are read and the existing crew, if any, is found.
2. *New rows are created*: agents, then tasks, then the new tasks' reads.
   Nothing points at a new row yet, so a failure here (or Ctrl-C) deletes
   exactly what was created and leaves the installation as it was. No row that
   existed before has been touched, so no such row can be lost with them.
3. *The crew is saved*, naming the reused and the new rows. A failure is
   handled as in step 2. From here on the crew names every new row, so new
   rows are never deleted again.
4. *Existing rows are updated* to the file's content, tasks being moved to
   their agent here and not earlier. A failure leaves a crew whose every row
   exists; some rows still hold the previous content, and running the import
   again finishes the job. What that second run can no longer do is step 5
   for the first: a row the file dropped is by then no longer listed by the
   crew, so it stays behind, used by nothing.
5. *Rows the file no longer has are deleted*, judged against the crews, flows
   and tasks as they are at that moment: a row another crew lists or names, or
   any flow mentions, stays; so does an agent that a task which is not being
   deleted is still assigned to.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any, Mapping, Sequence

from kasal.sdk.client import (
    ExistsError,
    ImportedCrew,
    KasalClient,
    KasalError,
    _id_of,
    _object,
    _rows,
)
from kasal.sdk.import_rows import (
    _AGENT_CLEARED_WITH_NULL,
    _CREW_COPIED,
    AGENT_FIELDS_NOT_SENT,
    AGENT_FIELDS_SENT,
    AGENT_NODE,
    AGENT_NOT_CLEARABLE,
    AGENT_UPDATE_DEFAULTS,
    CREW_FIELDS_SENT,
    TASK_CLEARED_WITH_NULL,
    TASK_CONFIG_FIELDS_SENT,
    TASK_FIELDS_NOT_SENT,
    TASK_FIELDS_SENT,
    TASK_NODE,
    TASK_NOT_CLEARABLE,
    TASK_UPDATE_DEFAULTS,
    agent_body,
    agent_name,
    agent_update,
    check_types,
    check_unique_names,
    row_name,
    task_body,
    task_name,
    task_update,
)

if TYPE_CHECKING:
    from kasal.sdk.definitions import Definition

__all__ = [
    "AGENT_FIELDS_NOT_SENT",
    "AGENT_FIELDS_SENT",
    "AGENT_NOT_CLEARABLE",
    "AGENT_UPDATE_DEFAULTS",
    "CREW_FIELDS_SENT",
    "TASK_CLEARED_WITH_NULL",
    "TASK_CONFIG_FIELDS_SENT",
    "TASK_FIELDS_NOT_SENT",
    "TASK_FIELDS_SENT",
    "TASK_NOT_CLEARABLE",
    "TASK_UPDATE_DEFAULTS",
    "_AGENT_CLEARED_WITH_NULL",
    "agent_name",
    "check_unique_names",
    "import_crew",
    "named",
    "task_name",
]

# The names the tests of this module build row bodies with.
_agent_body = agent_body
_task_body = task_body


def _bare(node_id: str, prefix: str) -> str:
    """A node id without its ``agent-`` / ``task-`` prefix."""
    return node_id[len(prefix) :] if node_id.startswith(prefix) else node_id


def _data(node: Mapping[str, Any]) -> Mapping[str, Any]:
    data = node.get("data")
    return data if isinstance(data, Mapping) else {}


def named(
    rows: Sequence[Mapping[str, Any]], name: str, kind: str
) -> Mapping[str, Any] | None:
    """The crew or flow called ``name``, as the server itself would find it.

    The server compares names exactly (case and spaces count). It refuses a
    second crew of one name, yet two can exist from before that rule or from
    two saves at the same moment; choosing one of them silently would update
    the wrong crew.

    Raises:
        KasalError: more than one row has this name.
    """
    same = [row for row in rows if row.get("name") == name]
    if len(same) > 1:
        ids = ", ".join(str(row.get("id")) for row in same)
        raise KasalError(
            409,
            f"{len(same)} {kind}s on this server are named {name!r} (ids {ids}); "
            f"rename or delete all but one, then run again",
        )
    return same[0] if same else None


class _CrewImport:
    """One crew import: which row holds each node, and what was created for it."""

    def __init__(self, client: KasalClient, raw: Mapping[str, Any]) -> None:
        self.client = client
        self.nodes: list[dict[str, Any]] = [dict(n) for n in raw.get("nodes") or []]
        self.edges: list[dict[str, Any]] = [dict(e) for e in raw.get("edges") or []]
        self._types = {str(n.get("id") or ""): str(n.get("type")) for n in self.nodes}
        self.row_by_node: dict[str, str] = {}  # node id in the file -> row id
        self.agent_ids: dict[str, str] = {}  # every alias of an agent -> row id
        self.task_ids: dict[str, str] = {}
        self.task_names: dict[str, str] = {}
        self.created_agents: list[str] = []
        self.created_tasks: list[str] = []
        self._reused: set[str] = set()  # node ids whose row existed before
        self._previous_agents: dict[str, str] = {}  # name -> row id, not yet reused
        self._previous_tasks: dict[str, str] = {}

    def _of(self, node_type: str) -> list[dict[str, Any]]:
        return [node for node in self.nodes if node.get("type") == node_type]

    @property
    def agent_rows(self) -> list[str]:
        """The agents' row ids, in file order."""
        return [self.row_by_node[str(n.get("id") or "")] for n in self._of(AGENT_NODE)]

    @property
    def task_rows(self) -> list[str]:
        """The tasks' row ids, in file order."""
        return [self.row_by_node[str(n.get("id") or "")] for n in self._of(TASK_NODE)]

    # ------------------------------------------------------ the previous import

    async def read_previous(
        self, previous: Mapping[str, Any], crews: Sequence[Mapping[str, Any]]
    ) -> None:
        """Decide which nodes reuse a row of the existing crew. Reads only.

        A row is reused by name. A row another crew uses as well is left alone
        (this import then makes a row of its own): updating it would change
        that other crew too.
        """
        shared = _other_crews(previous, crews)
        for path, ids, names in (
            ("/agents", previous.get("agent_ids"), self._previous_agents),
            ("/tasks", previous.get("task_ids"), self._previous_tasks),
        ):
            for row_id in ids or []:
                if str(row_id) in shared:
                    continue
                try:
                    row = await self.client.request("GET", f"{path}/{row_id}")
                except KasalError as error:
                    if error.status_code in (403, 404):
                        continue  # gone, or not this workspace's: nothing to reuse
                    raise
                name = str(_object(row, f"{path} row").get("name") or "")
                names.setdefault(name, str(row_id))
        for node in self.nodes:
            previous_rows = (
                self._previous_agents
                if node.get("type") == AGENT_NODE
                else self._previous_tasks if node.get("type") == TASK_NODE else None
            )
            if previous_rows is None:
                continue
            row_id = previous_rows.pop(row_name(node), None)
            if row_id is not None:
                self._place(node, row_id)
                self._reused.add(str(node.get("id") or ""))

    def _place(self, node: Mapping[str, Any], row_id: str) -> None:
        """Record that ``row_id`` holds this node, under every name the file uses."""
        node_id = str(node.get("id") or "")
        data = _data(node)
        self.row_by_node[node_id] = row_id
        if node.get("type") == AGENT_NODE:
            aliases = (node_id, _bare(node_id, "agent-"), data.get("agentId"))
            for alias in (*aliases, data.get("id")):
                if alias:
                    self.agent_ids.setdefault(str(alias), row_id)
            return
        aliases = (node_id, _bare(node_id, "task-"), data.get("taskId"))
        for alias in (*aliases, data.get("id")):
            if alias:
                self.task_ids.setdefault(str(alias), row_id)
        name = task_name(data)
        if name:
            self.task_names.setdefault(name, row_id)

    # --------------------------------------------------------------- new rows

    async def create_new_rows(self) -> None:
        """Create a row for every node that reuses none (step 2)."""
        for node in self._of(AGENT_NODE):
            if str(node.get("id") or "") in self._reused:
                continue
            created = await self.client.request(
                "POST", "/agents", json=agent_body(_data(node))
            )
            created_id = _id_of(created, "agent")
            self.created_agents.append(created_id)
            self._place(node, created_id)
        new_tasks = [
            node
            for node in self._of(TASK_NODE)
            if str(node.get("id") or "") not in self._reused
        ]
        for node in new_tasks:
            body = task_body(_data(node), self._agent_for(node))
            created = await self.client.request("POST", "/tasks", json=body)
            created_id = _id_of(created, "task")
            self.created_tasks.append(created_id)
            self._place(node, created_id)
        contexts = self._contexts()
        for node in new_tasks:
            row_id = self.row_by_node[str(node.get("id") or "")]
            if contexts[row_id]:
                await self.client.request(
                    "PUT", f"/tasks/{row_id}", json={"context": contexts[row_id]}
                )

    def _agent_for(self, node: Mapping[str, Any]) -> str | None:
        """The agent a task runs on: its last agent->task edge, else the id it names."""
        node_id = node.get("id")
        sources = [
            str(edge.get("source"))
            for edge in self.edges
            if edge.get("target") == node_id
            and self._types.get(str(edge.get("source"))) == AGENT_NODE
            and str(edge.get("source")) in self.row_by_node
        ]
        if sources:
            return self.row_by_node[sources[-1]]
        data = _data(node)
        for alias in (data.get("agent_id"), data.get("agentId")):
            if alias and str(alias) in self.agent_ids:
                return self.agent_ids[str(alias)]
        return None

    # ------------------------------------------------------------ dependencies

    def _reads(self, node: Mapping[str, Any]) -> list[str]:
        """Node ids (or other aliases) of the tasks this task reads from."""
        node_id = str(node.get("id") or "")
        listed = [str(item) for item in _data(node).get("context") or []]
        drawn = [
            str(edge.get("source"))
            for edge in self.edges
            if edge.get("target") == node_id
            and self._types.get(str(edge.get("source"))) == TASK_NODE
        ]
        return listed + drawn

    def _contexts(self) -> dict[str, list[str]]:
        """Task row id -> the row ids of the tasks it reads from."""
        contexts: dict[str, list[str]] = {}
        for node in self._of(TASK_NODE):
            row_id = self.row_by_node.get(str(node.get("id") or ""))
            if row_id is None:
                continue
            reads = [
                self.task_ids[old] for old in self._reads(node) if old in self.task_ids
            ]
            contexts[row_id] = [r for r in dict.fromkeys(reads) if r != row_id]
        return contexts

    def ordered_tasks(self) -> list[str]:
        """The task rows, each after the tasks it reads; file order otherwise.

        The server runs a saved crew's tasks in the order the crew lists them.
        A file that lists a task before one it reads would run it first, with
        nothing to read. Tasks that read each other in a circle keep file order.
        """
        contexts = self._contexts()
        ordered: list[str] = []
        remaining = list(self.task_rows)
        while remaining:
            ready = next(
                (
                    row
                    for row in remaining
                    if all(
                        dep in ordered or dep not in remaining for dep in contexts[row]
                    )
                ),
                remaining[0],
            )
            ordered.append(ready)
            remaining.remove(ready)
        return ordered

    # ------------------------------------------------------------------ canvas

    def _canvas_id(self, node_id: str) -> str:
        node_type = self._types.get(node_id, "")
        if node_type not in (AGENT_NODE, TASK_NODE) or node_id not in self.row_by_node:
            return node_id  # a manager node, or an edge end that is no node
        prefix = "agent" if node_type == AGENT_NODE else "task"
        return f"{prefix}-{self.row_by_node[node_id]}"

    def canvas(self) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        """The file's nodes and edges, pointed at the rows that hold them."""
        nodes = []
        for node in self.nodes:
            node_id = str(node.get("id") or "")
            row_id = self.row_by_node.get(node_id)
            data = dict(_data(node))
            if row_id and node.get("type") == AGENT_NODE:
                data.update(agentId=row_id, id=row_id, type="agent")
            elif row_id and node.get("type") == TASK_NODE:
                data.update(taskId=row_id, id=row_id, type="task")
            nodes.append({**node, "id": self._canvas_id(node_id), "data": data})
        edges = [
            {
                **edge,
                "source": self._canvas_id(str(edge.get("source"))),
                "target": self._canvas_id(str(edge.get("target"))),
            }
            for edge in self.edges
        ]
        return nodes, edges

    # ---------------------------------------------------------- existing rows

    async def update_existing_rows(self) -> None:
        """Bring the reused rows to the file's content (step 4).

        Agents first, then tasks: a task is moved to its agent only once that
        agent holds the file's content.

        Raises:
            KasalError: a row was deleted while the import ran (404). The crew
                is saved and names it; running the import again creates it.
        """
        contexts = self._contexts()
        for node in self.nodes:
            node_id = str(node.get("id") or "")
            if node_id not in self._reused:
                continue
            row_id = self.row_by_node[node_id]
            if node.get("type") == AGENT_NODE:
                route = f"/agents/{row_id}/full"
                update = agent_update(agent_body(_data(node)))
            else:
                route = f"/tasks/{row_id}"
                update = task_update(
                    task_body(_data(node), self._agent_for(node)), contexts[row_id]
                )
            try:
                await self.client.request("PUT", route, json=update)
            except KasalError as error:
                if error.status_code != 404:
                    raise
                raise KasalError(
                    404,
                    f"the row of {row_name(node)!r} ({row_id}) was deleted while "
                    "the crew was being imported; the crew is saved, run the "
                    "import again to create the row",
                ) from None

    # ----------------------------------------------------------------- cleanup

    async def discard_created_rows(self) -> None:
        """Delete the rows this import created (steps 2 and 3 only).

        Safe because no row that existed before was changed yet: the only
        tasks assigned to a created agent are created tasks, so deleting the
        agent cannot take an older task with it.
        """
        for path, ids in (
            ("/tasks", self.created_tasks),
            ("/agents", self.created_agents),
        ):
            for row_id in ids:
                try:
                    await self.client.request("DELETE", f"{path}/{row_id}")
                except KasalError:
                    continue  # gone already; a leftover row is not worth a second error

    async def remove_dropped_rows(self, previous: Mapping[str, Any]) -> None:
        """Delete rows of the previous import the file no longer has (step 5).

        Judged against the server as it is now, not as it was when the import
        began: a crew or flow saved in between counts. A row stays when
        another crew lists it or names it on its canvas, or when any saved
        flow mentions its id (a flow's step that points at a deleted task is
        skipped by the server without an error). An agent also stays while a
        task that is not being deleted is assigned to it: deleting an agent
        deletes its tasks.
        """
        kept_agents = set(self.agent_rows)
        kept_tasks = set(self.task_rows)
        dropped_agents = [
            str(a) for a in previous.get("agent_ids") or [] if str(a) not in kept_agents
        ]
        dropped_tasks = [
            str(t) for t in previous.get("task_ids") or [] if str(t) not in kept_tasks
        ]
        if not dropped_agents and not dropped_tasks:
            return
        crews = _rows(await self.client.request("GET", "/crews"), "crews")
        flows = _rows(await self.client.request("GET", "/flows"), "flows")
        elsewhere = _other_crews(previous, crews) + json.dumps(flows, default=str)
        tasks = [t for t in dropped_tasks if t not in elsewhere]
        for task_id in tasks:
            await self._delete("/tasks", task_id)
        all_tasks = _rows(await self.client.request("GET", "/tasks"), "tasks")
        in_use = {
            str(task.get("agent_id"))
            for task in all_tasks
            if isinstance(task, Mapping) and task.get("agent_id")
        }
        for agent_id in dropped_agents:
            if agent_id not in elsewhere and agent_id not in in_use:
                await self._delete("/agents", agent_id)

    async def _delete(self, path: str, row_id: str) -> None:
        """Delete a leftover row, best effort.

        The crew is saved and correct by now; a row that is gone already, or
        that the caller may not delete, must not turn that into a failure.
        """
        try:
            await self.client.request("DELETE", f"{path}/{row_id}")
        except KasalError:
            return


def _other_crews(
    previous: Mapping[str, Any], crews: Sequence[Mapping[str, Any]]
) -> str:
    """Every other crew of the workspace as text, to look row ids up in."""
    crew_id = str(previous.get("id"))
    return json.dumps(
        [crew for crew in crews if str(crew.get("id")) != crew_id], default=str
    )


async def import_crew(
    client: KasalClient, defn: "Definition", *, replace: bool = True
) -> ImportedCrew:
    """Save the crew with agent and task rows of its own; update it when it exists.

    The module docstring explains the order of the calls and what the server
    looks like after a failure at each step.

    Raises:
        ExistsError: a crew of this name exists and ``replace`` is False
            (nothing is changed).
        DefinitionError: two agents, or two tasks, of the crew end up with one
            name, or a value has a type the server refuses (nothing is changed).
        KasalError: the server refused a call, or holds two crews of this name.
    """
    raw = defn.raw
    name = str(raw.get("name") or defn.name or "").strip()
    if not name:
        raise KasalError(None, "the crew definition has no name")
    nodes = raw.get("nodes") or []
    check_unique_names(nodes)
    check_types(nodes)
    existing = _rows(await client.request("GET", "/crews"), "crews")
    previous = named(existing, name, "crew")
    if previous is not None and not replace:
        raise ExistsError("crew", name, str(previous.get("id")))

    work = _CrewImport(client, raw)
    if previous is not None:
        await work.read_previous(previous, existing)
    try:
        await work.create_new_rows()
        canvas_nodes, canvas_edges = work.canvas()
        body: dict[str, Any] = {
            "name": name,
            "nodes": canvas_nodes,
            "edges": canvas_edges,
            "agent_ids": work.agent_rows,
            "task_ids": work.ordered_tasks(),
        }
        body.update({key: raw[key] for key in _CREW_COPIED if raw.get(key) is not None})
        saved = await client.request(
            "POST",
            "/crews",
            json=body,
            # Only an existing crew is saved over. A crew that appeared under
            # this name since the list was read answers 409 instead.
            params={"overwrite": "true"} if previous is not None else None,
        )
    except BaseException as error:
        # Also on Ctrl-C and cancellation: rows nobody points at must not stay.
        await work.discard_created_rows()
        if isinstance(error, KasalError) and error.status_code == 409 and not replace:
            raise ExistsError("crew", name, "unknown") from None
        raise
    if previous is not None:
        await work.update_existing_rows()
        await work.remove_dropped_rows(previous)
    return ImportedCrew(
        crew_id=_id_of(saved, "crew"),
        name=name,
        agent_ids=work.agent_ids,
        task_ids=work.task_ids,
        source_id=str(raw.get("id") or ""),
        task_names=work.task_names,
    )
