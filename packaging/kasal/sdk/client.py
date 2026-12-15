"""Kasal's REST API as a small async client: import a definition, run it, read it back.

The client holds no logic of its own about crews or flows beyond what the UI
does when it imports a file. It speaks to one ``httpx.AsyncClient``, and does
not care whether that client reaches a deployed Kasal over the network
(``transport.remote_app``) or the app loaded into this process
(``transport.local_app``): the calls are the same.

Two things are deliberate about errors:

- Every failure is a ``KasalError`` with the status code and the server's
  ``detail``. The request body is never part of the message. Bodies carry tool
  configurations, and those carry credentials.
- A 422 from the server lists each rejected field together with the value that
  was sent. Only the field path and the message are kept, for the same reason.

A redirect is a failure too. Kasal's API never redirects; a 3xx comes from
whatever stands in front of it, almost always a sign-in page, and reading that
page as an answer would turn "you are not signed in" into "there are no crews".
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Awaitable, Callable, Mapping, Sequence

import httpx

if TYPE_CHECKING:  # the client reads .kind/.name/.raw only; no import at runtime
    from kasal.sdk.definitions import Definition

API_PREFIX = "/api/v1"
# REJECTED is where a run ends when a human-approval gate is refused (or times
# out with "reject" as its action). It never changes again, so it ends a wait.
TERMINAL_STATUSES = frozenset(
    {"COMPLETED", "FAILED", "CANCELLED", "STOPPED", "REJECTED"}
)
WAITING_FOR_APPROVAL = "WAITING_FOR_APPROVAL"
# The stop route acts only on these; for any other status it answers 200 and
# changes nothing (a queued run stays queued).
_STOPPABLE_STATUSES = frozenset({"RUNNING", "PREPARING"})
_STOPPING_STATUSES = frozenset({"STOPPING", "STOPPED"})
_HISTORY_PAGE = 100
_TRACE_PAGE = 1000
#: How many polls in a row may fail before a wait gives up. A run takes hours;
#: one gateway timeout or dropped connection must not end the wait while the
#: run carries on at the server.
MAX_POLL_FAILURES = 5
_MAX_BACKOFF_SECONDS = 30.0
#: The longest a "try again later" (429) answer may make one poll wait.
_MAX_RETRY_AFTER_SECONDS = 120.0
#: How many polls in a row a run may say it waits for an approval while the
#: server shows this caller no approval to give. A poll or two is normal (the
#: status and the approval are written apart, and after an approval the run
#: takes a moment to resume); beyond that, the gate belongs to someone else.
MAX_UNSEEN_GATE_POLLS = 15
#: Answers to an approval that mean somebody else decided it first.
_DECIDED_ELSEWHERE = frozenset({404, 409, 410})

Sleep = Callable[[float], Awaitable[None]]


class KasalError(RuntimeError):
    """A request to Kasal failed.

    ``status_code`` is the HTTP status, or None when no response arrived (the
    server could not be reached) or the failure is the client's own finding
    (a flow that names a crew nobody imported).
    """

    def __init__(
        self,
        status_code: int | None,
        detail: str,
        *,
        retry_after: float | None = None,
    ) -> None:
        self.status_code = status_code
        self.detail = detail
        #: Seconds the server asked to wait before trying again (429 / 503).
        self.retry_after = retry_after
        prefix = f"Kasal answered {status_code}" if status_code else "Kasal"
        super().__init__(f"{prefix}: {detail}")


class ExistsError(KasalError):
    """A crew or flow of this name exists and the import may not replace it.

    Nothing was changed on the server. ``kind`` is ``"crew"`` or ``"flow"``.
    """

    def __init__(self, kind: str, name: str, existing_id: str) -> None:
        self.kind = kind
        self.name = name
        self.existing_id = existing_id
        super().__init__(
            409,
            f"a {kind} named {name!r} already exists on this server "
            f"(id {existing_id}) and replacing it was not allowed",
        )


class ApprovalRequired(KasalError):
    """A flow stopped at a human-approval gate and nobody may approve it here.

    The run is still waiting on the server: approve it in the UI, or run again
    with approval switched on.
    """

    def __init__(
        self,
        execution_id: str,
        approval_ids: Sequence[int],
        detail: str | None = None,
    ) -> None:
        self.execution_id = execution_id
        self.approval_ids = tuple(approval_ids)
        super().__init__(
            None,
            detail
            or f"run {execution_id} is waiting for a human approval "
            f"(approval {', '.join(str(a) for a in self.approval_ids) or 'unknown'})",
        )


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


def _detail(response: httpx.Response) -> str:
    """The server's explanation of a failed call, without anything we sent.

    A validation error (422) echoes each rejected value under ``input``; only
    ``loc`` and ``msg`` are kept.
    """
    try:
        body = response.json()
    except ValueError:
        return response.reason_phrase or "no detail"
    detail = body.get("detail") if isinstance(body, dict) else None
    if isinstance(detail, str):
        return detail
    if isinstance(detail, list):
        parts = []
        for item in detail:
            if isinstance(item, dict):
                where = ".".join(str(p) for p in item.get("loc", ()))
                parts.append(f"{where}: {item.get('msg', 'invalid')}")
        if parts:
            return "; ".join(parts)
    return response.reason_phrase or "no detail"


class KasalClient:
    """Import crew and flow definitions, start runs and read their results."""

    def __init__(self, http: httpx.AsyncClient) -> None:
        self._http = http

    # ------------------------------------------------------------------ HTTP

    async def request(
        self,
        method: str,
        path: str,
        *,
        json: Any = None,
        params: Mapping[str, Any] | None = None,
    ) -> Any:
        """Call ``/api/v1<path>`` and return the decoded body (None for 204).

        Raises:
            KasalError: for a transport failure, a redirect, or any status of
                400 and above.
        """
        try:
            response = await self._http.request(
                method, f"{API_PREFIX}{path}", json=json, params=params
            )
        except httpx.HTTPError as error:
            raise KasalError(
                None, f"{method} {path} did not get an answer ({type(error).__name__})"
            ) from None
        if response.status_code >= 400:
            raise KasalError(
                response.status_code,
                f"{method} {path}: {_detail(response)}",
                retry_after=_retry_after(response),
            )
        if response.status_code >= 300:
            raise KasalError(
                response.status_code,
                f"{method} {path}: the server redirected the request, probably to "
                "a sign-in page; check the server address and the sign-in",
            )
        if response.status_code == 204 or not response.content:
            return None
        try:
            return response.json()
        except ValueError:
            raise KasalError(
                response.status_code, f"{method} {path}: the answer is not JSON"
            ) from None

    # ----------------------------------------------------------------- tools

    async def missing_tools(self, tool_ids: Sequence[str]) -> list[str]:
        """The ids among ``tool_ids`` that are not enabled in the caller's workspace.

        Reads only. A caller that may not change a workspace (a run against a
        deployed server without permission to enable tools) uses this to refuse
        the run and name the tools, where ``ensure_tools`` would enable them.
        """
        wanted = list(dict.fromkeys(str(t) for t in tool_ids))
        if not wanted:
            return []
        enabled = _object(await self.request("GET", "/tools/enabled"), "tools/enabled")
        have = {
            _id_of(tool, "tools/enabled")
            for tool in _rows(enabled.get("tools", []), "tools/enabled")
        }
        return [tool_id for tool_id in wanted if tool_id not in have]

    async def ensure_tools(self, tool_ids: Sequence[str]) -> list[str]:
        """Make the named tools usable in the caller's workspace.

        A run only sees tools that are enabled for the workspace it runs in. A
        fresh installation enables the Power BI and metric-view tools for one
        seeded workspace only, so a crew imported anywhere else would run with
        an agent that has no tool, and say nothing about it.

        Only tools the server lists are touched, and only those not enabled
        yet. Enabling is an admin action: a caller without that role gets one
        error naming every tool an admin has to enable, before anything else
        of the run has been changed.

        Returns:
            The ids this call enabled (empty when all were enabled already).

        Raises:
            KasalError: a tool id the server does not know (404), or the
                caller may not manage the workspace's tools (403).
        """
        missing = await self.missing_tools(tool_ids)
        if not missing:
            return []
        for tool_id in missing:
            if not tool_id.isdigit():
                raise KasalError(None, f"tool id {tool_id!r} is not a tool number")
        known = {
            _id_of(tool, "tools")
            for tool in _rows(await self.request("GET", "/tools"), "tools")
        }
        unknown = [tool_id for tool_id in missing if tool_id not in known]
        if unknown:
            raise KasalError(
                404,
                f"tool {', '.join(unknown)} does not exist on this server",
            )
        changed: list[str] = []
        for tool_id in missing:
            try:
                mapping = _object(
                    await self.request("POST", f"/group-tools/{tool_id}"), "group-tools"
                )
                if not mapping.get("enabled", False):
                    await self.request(
                        "PATCH",
                        f"/group-tools/{tool_id}/enabled",
                        json={"enabled": True},
                    )
            except KasalError as error:
                if error.status_code == 403:
                    raise KasalError(
                        403,
                        "these tools are not enabled in this workspace, and only "
                        "a workspace admin can enable them: "
                        + ", ".join(
                            _tool_label(t) for t in missing if t not in changed
                        ),
                    ) from None
                raise
            changed.append(tool_id)
        return changed

    # --------------------------------------------------------------- imports

    async def find_existing(
        self, *, crews: Sequence[str], flow: str | None = None
    ) -> list[str]:
        """Which of these crew names, and this flow name, the server already has.

        Reads only, so a caller that may not replace anything can refuse a run
        before the first row is written. Names are compared as the server
        compares them: exactly, case and spaces included. Both lists are read
        whole; neither route pages.

        Returns:
            One entry per name found, e.g. ``["crew 'Sales'", "flow 'Nightly'"]``;
            empty when none exists.

        Raises:
            KasalError: the server holds more than one crew (or flow) of a
                name, so "the existing one" has no single meaning.
        """
        from kasal.sdk.imports import named

        found: list[str] = []
        wanted = list(dict.fromkeys(name.strip() for name in crews if name.strip()))
        if wanted:
            existing = _rows(await self.request("GET", "/crews"), "crews")
            for name in wanted:
                if named(existing, name, "crew") is not None:
                    found.append(f"crew {name!r}")
        if flow and flow.strip():
            flows = _rows(await self.request("GET", "/flows"), "flows")
            if named(flows, flow.strip(), "flow") is not None:
                found.append(f"flow {flow.strip()!r}")
        return found

    async def import_crew(
        self, defn: "Definition", *, replace: bool = True
    ) -> ImportedCrew:
        """Save a crew file as a crew of this server, with its own agent and task rows.

        A crew of the same name is updated in place: it keeps its id, and its
        agent and task rows are matched by name and updated, so their ids stay
        the same and a saved flow that uses the crew keeps working. Rows the
        file no longer has are deleted unless another crew or a flow uses them.

        Args:
            replace: False refuses to touch an existing crew of this name.

        Raises:
            ExistsError: a crew of this name exists and ``replace`` is False.
                Nothing was changed.
        """
        from kasal.sdk.imports import import_crew

        return await import_crew(self, defn, replace=replace)

    async def import_flow(
        self,
        defn: "Definition",
        crews: Sequence[ImportedCrew],
        *,
        replace: bool = True,
    ) -> str:
        """Save a flow file, pointed at the given imported crews; returns the flow id.

        Raises:
            ExistsError: a flow of this name exists and ``replace`` is False.
                Nothing was changed.
        """
        from kasal.sdk.flow_imports import import_flow

        return await import_flow(self, defn, crews, replace=replace)

    # ------------------------------------------------------------------ runs

    async def run_crew(
        self,
        crew_id: str,
        *,
        inputs: Mapping[str, Any] | None = None,
        model: str | None = None,
        run_timeout_seconds: int | None = None,
    ) -> str:
        """Start a saved crew; the server builds the run from the crew as saved.

        ``run_timeout_seconds`` is the whole-run limit the server enforces.
        """
        body: dict[str, Any] = {"inputs": dict(inputs or {})}
        if model:
            body["model"] = model
        if run_timeout_seconds is not None:
            body["run_timeout_seconds"] = run_timeout_seconds
        created = await self.request("POST", f"/crews/{crew_id}/run", json=body)
        return _execution_id(created)

    async def run_flow(
        self,
        flow_id: str,
        *,
        inputs: Mapping[str, Any] | None = None,
        model: str | None = None,
        run_timeout_seconds: int | None = None,
    ) -> str:
        """Start a saved flow.

        No nodes are sent: the server then loads the flow as saved, where the
        credentials of its crews decrypt on load. ``run_timeout_seconds`` is the
        whole-run limit the server enforces.
        """
        body: dict[str, Any] = {
            "execution_type": "flow",
            "flow_id": flow_id,
            "inputs": dict(inputs or {}),
            "agents_yaml": {},
            "tasks_yaml": {},
        }
        if model:
            body["model"] = model
        if run_timeout_seconds is not None:
            body["run_timeout_seconds"] = run_timeout_seconds
        created = await self.request("POST", "/executions", json=body)
        return _execution_id(created)

    async def status(self, execution_id: str) -> str:
        """The run's status, upper-cased (``RUNNING``, ``COMPLETED``, ...)."""
        answer = _object(
            await self.request("GET", f"/executions/{execution_id}/status"), "status"
        )
        return str(answer.get("status", "")).upper()

    async def wait(
        self,
        execution_id: str,
        *,
        poll_seconds: float = 2.0,
        timeout_seconds: float | None = None,
        auto_approve: bool = False,
        on_status: Callable[[str], None] | None = None,
        sleep: Sleep | None = None,
    ) -> dict[str, Any]:
        """Poll a run until it ends and return its full record.

        A poll that gets no answer, a 5xx or a 429 is retried with a growing
        pause (a ``Retry-After`` is honoured); only ``MAX_POLL_FAILURES``
        failures in a row end the wait. The run is not touched by that: it
        carries on at the server.

        At an approval gate with ``auto_approve`` on, an approval that somebody
        else decided first (in the UI) is not an error; the wait carries on
        and reports where the run went.

        Args:
            sleep: the pause between polls (``asyncio.sleep`` when omitted).

        Raises:
            ApprovalRequired: the run reached a human-approval gate and
                ``auto_approve`` is off, or the run waits at a gate the server
                does not show this caller. The run keeps waiting on the server.
            TimeoutError: ``timeout_seconds`` passed. The server was asked to
                stop the run, and the message says what it answered: a run
                that is queued or waiting at a gate is NOT stopped by that.
            KasalError: the server refused a call (a 4xx other than 429),
                redirected it, or did not answer ``MAX_POLL_FAILURES`` times
                in a row.
        """
        pause = sleep or asyncio.sleep
        started = time.monotonic()
        last = ""
        failures = 0
        retry_after: float | None = None
        gate = _Gate()
        while True:
            try:
                current = await self.status(execution_id)
                if current != last:
                    last = current
                    if on_status is not None:
                        on_status(current)
                if current in TERMINAL_STATUSES:
                    return await self.execution(execution_id)
                if current == WAITING_FOR_APPROVAL:
                    await self._pass_gate(execution_id, auto_approve, gate)
                else:
                    gate.unseen = 0
                failures = 0
                retry_after = None
            except ApprovalRequired:
                raise
            except KasalError as error:
                if not _is_transient(error):
                    raise
                failures += 1
                retry_after = error.retry_after
                if failures >= MAX_POLL_FAILURES:
                    raise KasalError(
                        error.status_code,
                        f"gave up waiting for run {execution_id} after {failures} "
                        f"polls in a row failed ({error.detail}); the run was not "
                        "stopped and may still be running on the server",
                    ) from None
            if (
                timeout_seconds is not None
                and time.monotonic() - started > timeout_seconds
            ):
                raise TimeoutError(
                    f"run {execution_id} did not finish within {timeout_seconds:g} s "
                    f"(last status {last or 'unknown'}); "
                    + await self._stop_after_timeout(execution_id)
                )
            delay = poll_seconds
            if failures:
                delay = min(max(poll_seconds, 1.0) * 2**failures, _MAX_BACKOFF_SECONDS)
            if retry_after is not None:
                # The server said when to come back; sooner only earns another 429.
                delay = max(delay, min(retry_after, _MAX_RETRY_AFTER_SECONDS))
            await pause(delay)

    async def _stop_after_timeout(self, execution_id: str) -> str:
        """Ask the server to stop a run that timed out; say what it did."""
        try:
            answer = await self.stop(execution_id)
        except KasalError as error:
            return (
                f"the request to stop it failed ({error.detail}), so it may still "
                "be running on the server"
            )
        after = str(answer.get("status", "")).upper()
        if after in _STOPPING_STATUSES:
            return "the server is stopping it"
        if after in TERMINAL_STATUSES:
            return f"it had ended in the meantime ({after})"
        return (
            f"the server did not stop it because its status is {after or 'unknown'} "
            "(only a running run can be stopped), so it may still start or "
            "continue on the server"
        )

    async def _pass_gate(
        self, execution_id: str, auto_approve: bool, gate: _Gate
    ) -> None:
        """Handle one poll of a run that says it waits for an approval."""
        answer = _object(
            await self.request("GET", f"/hitl/execution/{execution_id}"), "hitl"
        )
        pending = answer.get("pending_approval") or {}
        approval_id = pending.get("id")
        if approval_id is None:
            gate.unseen += 1
            if gate.unseen > MAX_UNSEEN_GATE_POLLS:
                raise ApprovalRequired(
                    execution_id,
                    [],
                    f"run {execution_id} waits for a human approval, and the server "
                    "shows this caller no approval to give (it may belong to "
                    "another workspace or already be decided); look at the run "
                    "in the UI",
                )
            return
        gate.unseen = 0
        if not auto_approve:
            raise ApprovalRequired(execution_id, [int(approval_id)])
        if int(approval_id) in gate.approved:
            return  # approved already; the run has not resumed yet
        try:
            await self.request(
                "POST",
                f"/hitl/approvals/{approval_id}/approve",
                json={"comment": "Approved automatically by a headless run"},
            )
        except KasalError as error:
            if error.status_code not in _DECIDED_ELSEWHERE:
                raise
            # Somebody approved or rejected it in the UI first. Not a failure:
            # the next poll shows where the run went.
        gate.approved.add(int(approval_id))

    async def execution(self, execution_id: str) -> dict[str, Any]:
        """The run's full record, including ``result``."""
        record = await self.request("GET", f"/executions/{execution_id}")
        return _object(record, "execution")

    async def traces(self, execution_id: str) -> list[dict[str, Any]]:
        """Every trace event of the run, oldest first; empty when none were recorded.

        The route returns 100 rows unless asked for more, so the events are
        read page by page until a page comes back short or brings nothing new.
        """
        rows: list[dict[str, Any]] = []
        seen: set[Any] = set()
        offset = 0
        while True:
            try:
                answer = await self.request(
                    "GET",
                    f"/traces/job/{execution_id}",
                    params={"limit": _TRACE_PAGE, "offset": offset},
                )
            except KasalError as error:
                if error.status_code == 404 and not rows:
                    return []
                raise
            page = list(_object(answer, "traces").get("traces", []))
            added = _append_new(rows, seen, page)
            if len(page) < _TRACE_PAGE or not added:
                return rows
            offset += len(page)

    async def history(self, execution_id: str) -> list[dict[str, Any]]:
        """What the conversion tools stored for this run, newest first.

        This is where a metric-view run keeps its YAML and SQL and a
        configuration run keeps the proposed pipeline configuration. The
        router's own prefix is ``/api/converters``, so the path repeats ``api``.

        Filtered by run, the route returns every row at once and ignores
        ``limit`` and ``offset``. Reading stops as soon as a page brings no row
        that was not seen before, which also holds should the route start
        paging one day.
        """
        rows: list[dict[str, Any]] = []
        seen: set[Any] = set()
        offset = 0
        while True:
            answer = await self.request(
                "GET",
                "/api/converters/history",
                params={
                    "execution_id": execution_id,
                    "limit": _HISTORY_PAGE,
                    "offset": offset,
                },
            )
            page = list(_object(answer, "history").get("history", []))
            added = _append_new(rows, seen, page)
            if len(page) < _HISTORY_PAGE or not added:
                return rows
            offset += len(page)

    async def stop(self, execution_id: str) -> dict[str, Any]:
        """Ask the server to stop a run and return its answer.

        The answer's ``status`` tells what happened: ``STOPPING`` / ``STOPPED``
        when the run is being stopped. The server stops only a run that is
        running; for a queued run or one waiting at an approval gate it answers
        with that status and changes nothing.
        """
        answer = await self.request(
            "POST",
            f"/executions/{execution_id}/stop",
            json={"stop_type": "graceful", "reason": "Stopped by the headless client"},
        )
        return _object(answer, "stop")


@dataclass
class _Gate:
    """What one wait knows about the approval gates of its run."""

    approved: set[int] = field(default_factory=set)
    unseen: int = 0  # polls in a row that showed a wait and no approval


def _is_transient(error: KasalError) -> bool:
    """No answer at all, the server (or a gateway before it) failing, or "slow down".

    A 429 says nothing about the run: the caller polled too fast, or a
    gateway is rationing requests.
    """
    return (
        error.status_code is None
        or error.status_code >= 500
        or error.status_code == 429
    )


def _retry_after(response: httpx.Response) -> float | None:
    """The ``Retry-After`` of an answer in seconds, when it gives a number."""
    value = response.headers.get("retry-after", "").strip()
    try:
        seconds = float(value)
    except ValueError:
        return None  # absent, or a date: the ordinary backoff applies
    return seconds if seconds >= 0 else None


def _append_new(
    rows: list[dict[str, Any]], seen: set[Any], page: Sequence[Mapping[str, Any]]
) -> int:
    """Add the rows of ``page`` not seen before (by ``id``); return how many."""
    added = 0
    for row in page:
        key = row.get("id") if isinstance(row, Mapping) else None
        if key is None:
            key = repr(row)  # a row without an id: its content is its identity
        if key in seen:
            continue
        seen.add(key)
        rows.append(dict(row))
        added += 1
    return added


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


def _tool_label(tool_id: str) -> str:
    """``Title (id)`` for a tool this package knows, else the id."""
    from kasal.sdk.definitions import TOOL_TITLES

    title = TOOL_TITLES.get(tool_id)
    return f"{title} ({tool_id})" if title else tool_id


def _execution_id(created: Any) -> str:
    execution_id = (
        (created or {}).get("execution_id") if isinstance(created, dict) else None
    )
    if not execution_id:
        raise KasalError(
            None, "the server started no run (no execution id in its answer)"
        )
    return str(execution_id)
