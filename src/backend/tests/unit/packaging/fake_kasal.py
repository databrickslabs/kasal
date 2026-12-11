"""A stand-in for Kasal's REST API, as strict as the real routes where it matters.

The client tests run against this instead of a server. A fake that accepts
more than the real server does hides exactly the defects the tests are for, so
each rule below is taken from the route it stands for:

- history filtered by run returns every row of the caller's workspace and
  ignores ``limit``/``offset`` (``services/powerbi/conversions.py``);
- traces return 100 rows unless asked for more (``api/execution_trace_router.py``);
- stop acts only on a run that is RUNNING or PREPARING and otherwise answers
  200 with the unchanged status (``api/executions_router.py``);
- a crew, flow or run-by-id path parameter must be a UUID (422 otherwise);
- adding or enabling a workspace tool needs an admin (``api/group_tools_router.py``);
- a crew's canvas node needs ``id``, ``type``, a ``position`` of two numbers
  and ``data.label``; node data keeps only the keys of
  ``schemas/crew.py::NodeData``; an edge needs ``id``, ``source``, ``target``;
- an agent or task row is validated by type as ``schemas/agent.py`` and
  ``schemas/task.py`` do (a decimal is no whole number, a number is no text),
  a new agent gets the schema's defaults, and code execution is always off;
- an update drops a null it is sent, except for the agent's model overrides
  and a task's guardrail; a task's ``config`` replaces the stored one;
- **deleting an agent deletes every task assigned to it**
  (``repositories/agent_repository.py::delete_with_tasks``);
- running a crew by id refuses engine settings in ``inputs``, unknown body
  keys, and a crew that cannot be run whole
  (``services/execution/saved_crew_run.py``);
- an approval that was decided already answers 409 (``api/hitl_router.py``).
"""

import json
import uuid
from typing import Any

import httpx

NODE_DATA_KEYS = frozenset(
    {
        "label",
        "role",
        "goal",
        "backstory",
        "tools",
        "tool_configs",
        "agentId",
        "taskId",
        "llm",
        "function_calling_llm",
        "max_iter",
        "max_rpm",
        "max_execution_time",
        "verbose",
        "allow_delegation",
        "cache",
        "memory",
        "embedder_config",
        "system_template",
        "prompt_template",
        "response_template",
        "allow_code_execution",
        "code_execution_mode",
        "max_retry_limit",
        "use_system_prompt",
        "respect_context_window",
        "type",
        "description",
        "expected_output",
        "icon",
        "advanced_config",
        "config",
        "context",
        "async_execution",
        "knowledge_sources",
        "markdown",
        "llm_guardrail",
    }
)
AGENT_NULL_CLEARS = frozenset(
    {
        "execution_effort",
        "max_tokens",
        "temperature",
        "thinking_budget_tokens",
        "reasoning_effort",
    }
)
TASK_NULL_CLEARS = frozenset({"llm_guardrail"})
STOPPABLE = frozenset({"RUNNING", "PREPARING"})

# What schemas/agent.py gives a new agent for a field the request leaves out.
AGENT_DEFAULTS: dict[str, Any] = {
    "name": "Unnamed Agent",
    "llm": "the-default-model",
    "tools": [],
    "skills": [],
    "tool_configs": {},
    "max_iter": 25,
    "max_rpm": 10,
    "verbose": False,
    "allow_delegation": False,
    "cache": True,
    "memory": True,
    "allow_code_execution": False,
    "code_execution_mode": "safe",
    "max_retry_limit": 2,
    "use_system_prompt": True,
    "respect_context_window": True,
    "knowledge_sources": [],
    "inject_date": True,
}
TASK_DEFAULTS: dict[str, Any] = {
    "tools": [],
    "tool_configs": {},
    "async_execution": False,
    "context": [],
    "config": {},
    "markdown": False,
    "human_input": False,
}
# Field -> the type the schema declares. "int" refuses a decimal with a
# fraction and text that is no number; "str" refuses a number; and so on.
AGENT_TYPES: dict[str, str] = {
    "name": "str",
    "role": "str",
    "goal": "str",
    "backstory": "str",
    "llm": "str",
    "temperature": "int",
    "thinking_budget_tokens": "int",
    "reasoning_effort": "str",
    "max_tokens": "int",
    "tools": "list",
    "skills": "list",
    "tool_configs": "dict",
    "function_calling_llm": "str",
    "max_iter": "int",
    "max_rpm": "int",
    "max_execution_time": "int",
    "verbose": "bool",
    "allow_delegation": "bool",
    "cache": "bool",
    "memory": "bool",
    "embedder_config": "dict",
    "system_template": "str",
    "prompt_template": "str",
    "response_template": "str",
    "allow_code_execution": "bool",
    "code_execution_mode": "str",
    "max_retry_limit": "int",
    "use_system_prompt": "bool",
    "respect_context_window": "bool",
    "knowledge_sources": "list",
    "inject_date": "bool",
    "date_format": "str",
}
AGENT_REQUIRED = ("role", "goal", "backstory")
AGENT_BOUNDS = {"temperature": (0, 100), "thinking_budget_tokens": (1024, None)}
TASK_TYPES: dict[str, str] = {
    "name": "str",
    "description": "str",
    "agent_id": "str",
    "expected_output": "str",
    "tools": "list",
    "tool_configs": "dict",
    "async_execution": "bool",
    "context": "list",
    "config": "dict",
    "markdown": "bool",
    "human_input": "bool",
    "converter_cls": "str",
}
TASK_REQUIRED = ("name", "description", "expected_output")
TASK_CONFIG_TYPES: dict[str, str] = {
    "cache_response": "bool",
    "cache_ttl": "int",
    "retry_on_fail": "bool",
    "guardrail_max_retries": "int",
    "timeout": "int",
    "priority": "int",
    "error_handling": "str",
    "output_file": "str",
    "output_json": "str",
    "output_pydantic": "str",
    "callback": "str",
    "callback_config": "dict",
    "human_input": "bool",
    "guardrail": "str",
    "markdown": "bool",
}
# services/execution/saved_crew_run.py::ENGINE_INPUT_KEYS, copied: the SDK's
# tests load without the backend. A key the route refuses and this list lacks
# only makes the fake more lenient there, which test_sdk_local_app covers
# against the real route.
ENGINE_INPUT_KEYS = frozenset(
    {
        "process",
        "manager_llm",
        "reasoning_llm",
        "reasoning_config",
        "tools",
        "max_rpm",
        "memory_backend_config",
        "manager_agent",
        "execution_effort",
        "resolved_effort",
        "reasoning",
        "planning",
        "planning_llm",
        "run_name",
        "flow_id",
        "correlation_id",
        "trigger_hops",
    }
)
RUN_BODY_KEYS = frozenset({"inputs", "model", "run_timeout_seconds"})


def _is_uuid(value: str) -> bool:
    try:
        uuid.UUID(value)
    except ValueError:
        return False
    return True


def _error(status: int, detail: str) -> httpx.Response:
    return httpx.Response(status, json={"detail": detail})


def _accepts(kind: str, value: Any) -> bool:
    """Whether pydantic, in its default mode, takes ``value`` for a field of ``kind``."""
    if kind == "int":
        if isinstance(value, bool) or isinstance(value, int):
            return True
        if isinstance(value, float):
            return value.is_integer()
        return isinstance(value, str) and value.strip().lstrip("+-").isdigit()
    if kind == "bool":
        if isinstance(value, bool):
            return True
        if isinstance(value, str):
            return value.strip().lower() in ("true", "false", "1", "0", "yes", "no")
        return value in (0, 1)
    if kind == "str":
        return isinstance(value, str)
    if kind == "dict":
        return isinstance(value, dict)
    return isinstance(value, list)


def _type_problem(
    body: dict, types: dict[str, str], prefix: str = "body"
) -> str | None:
    for key, value in body.items():
        if value is None or key not in types:
            continue
        if not _accepts(types[key], value):
            return f"{prefix}.{key}: Input should be a valid {types[key]}"
    return None


class FakeKasal:
    """Just enough of Kasal's REST API to import and run definitions."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str]] = []
        self.bodies: list[tuple[str, str, Any]] = []
        self.queries: list[tuple[str, dict[str, str]]] = []
        self.agents: dict[str, dict] = {}
        self.tasks: dict[str, dict] = {}
        self.crews: dict[str, dict] = {}
        self.flows: dict[str, dict] = {}
        self.enabled_tools: set[str] = set()
        self.known_tools = {"78", "86", "88", "90", "91", "92", "93", "94", "95"}
        self.add_enables = True
        self.admin = True
        self.group = "workspace-1"
        # Each poll takes the next entry; the last one repeats. An entry is a
        # status, or a Response / Exception for a poll that fails.
        self.statuses: list[Any] = ["COMPLETED"]
        self.current_status = "RUNNING"
        self.pending_approval: dict | None = None
        self.approved: list[int] = []
        self.decided: set[int] = set()  # approvals someone answered already
        self.stop_requests: list[str] = []
        self.stopped: list[str] = []
        self.runs: list[dict] = []  # the bodies runs were started with
        # Run id -> name of the crew it runs, and the crews whose runs end
        # FAILED. The first run of a crew is "run-crew-1", as it always was.
        self.run_crews: dict[str, str] = {}
        self.failing_crews: set[str] = set()
        self.running = 0  # runs started and not yet seen as ended
        self.most_running = 0
        self.history_rows: list[dict] = []
        self.trace_rows: list[dict] = [{"id": 1, "event_type": "x"}]
        self.fail: dict[tuple[str, str], Any] = {}
        self._count = 0

    def new_id(self) -> str:
        self._count += 1
        return f"00000000-0000-4000-8000-{self._count:012d}"

    def handler(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path.removeprefix("/api/v1")
        method = request.method
        self.calls.append((method, path))
        self.queries.append((path, dict(request.url.params)))
        body = json.loads(request.content) if request.content else None
        self.bodies.append((method, path, body))
        planned = self.fail.get((method, path))
        if isinstance(planned, BaseException):
            raise planned
        if planned is not None:
            return planned
        return self._route(method, path, body, request)

    # ------------------------------------------------------------------ routes

    def _route(
        self, method: str, path: str, body: Any, request: httpx.Request
    ) -> httpx.Response:
        parts = path.strip("/").split("/")
        head = parts[0]
        if head == "tools":
            return self._tools(path)
        if head == "group-tools":
            return self._group_tools(method, parts, body)
        if head == "agents":
            return self._agents(method, parts, body)
        if head == "tasks":
            return self._tasks(method, parts, body)
        if head == "crews":
            return self._crews(method, parts, body, request)
        if head == "flows":
            return self._flows(method, parts, body)
        if head == "executions":
            return self._executions(method, parts)
        if head == "hitl":
            return self._hitl(parts)
        if head == "traces":
            return self._traces(parts, request)
        if path == "/api/converters/history":
            # Filtered by run: every row of the caller's workspace, whatever
            # limit and offset say. Another workspace's rows are never shown.
            rows = [
                row
                for row in self.history_rows
                if row.get("group_id") in (None, self.group)
            ]
            return httpx.Response(200, json={"history": rows})
        return _error(404, f"no route {method} {path}")

    def _tools(self, path: str) -> httpx.Response:
        if path == "/tools/enabled":
            tools = [{"id": int(t)} for t in sorted(self.enabled_tools)]
            return httpx.Response(200, json={"tools": tools, "count": len(tools)})
        return httpx.Response(
            200, json=[{"id": int(t), "title": f"Tool {t}"} for t in self.known_tools]
        )

    def _group_tools(self, method: str, parts: list[str], body: Any) -> httpx.Response:
        if not self.admin:
            return _error(403, "Admin access required")
        tool_id = parts[1]
        if tool_id not in self.known_tools:
            return _error(404, "Tool not found")
        if method == "POST":
            if self.add_enables:
                self.enabled_tools.add(tool_id)
            return httpx.Response(
                201, json={"tool_id": int(tool_id), "enabled": self.add_enables}
            )
        if not isinstance((body or {}).get("enabled"), bool):
            return _error(400, "'enabled' boolean is required")
        self.enabled_tools.add(tool_id)
        return httpx.Response(200, json={"tool_id": int(tool_id), "enabled": True})

    # ---------------------------------------------------------- agents, tasks

    @staticmethod
    def _agent_problem(body: dict, *, create: bool) -> str | None:
        if create:
            for key in AGENT_REQUIRED:
                if body.get(key) is None:
                    return f"body.{key}: Field required"
        problem = _type_problem(body, AGENT_TYPES)
        if problem:
            return problem
        for key, (low, high) in AGENT_BOUNDS.items():
            value = body.get(key)
            if value is None:
                continue
            number = int(value)
            if (low is not None and number < low) or (
                high is not None and number > high
            ):
                return f"body.{key}: Input is out of range"
        configs = body.get("tool_configs") or {}
        if any(not isinstance(config, dict) for config in configs.values()):
            return "body.tool_configs: Input should be a valid dictionary"
        return None

    def _agents(self, method: str, parts: list[str], body: Any) -> httpx.Response:
        if method == "GET" and len(parts) == 1:
            return httpx.Response(200, json=list(self.agents.values()))
        if method == "POST":
            problem = self._agent_problem(body, create=True)
            if problem:
                return _error(422, problem)
            row_id = self.new_id()
            sent = {k: v for k, v in body.items() if v is not None}
            row = {"id": row_id, **json.loads(json.dumps(AGENT_DEFAULTS)), **sent}
            row["allow_code_execution"] = False  # the schema forces it off
            self.agents[row_id] = row
            return httpx.Response(201, json=row)
        row_id = parts[1]
        if row_id not in self.agents:
            return _error(404, "Agent not found")
        if method == "GET":
            return httpx.Response(200, json=self.agents[row_id])
        if method == "DELETE":
            del self.agents[row_id]
            # delete_with_tasks: the agent's tasks go with it
            for task_id in [
                t for t, row in self.tasks.items() if row.get("agent_id") == row_id
            ]:
                del self.tasks[task_id]
            return httpx.Response(204)
        problem = self._agent_problem(body, create=False)
        if problem:
            return _error(422, problem)
        for key, value in body.items():
            if value is not None or key in AGENT_NULL_CLEARS:
                self.agents[row_id][key] = value
        self.agents[row_id]["allow_code_execution"] = False
        return httpx.Response(200, json=self.agents[row_id])

    @staticmethod
    def _task_problem(body: dict, *, create: bool) -> str | None:
        if create:
            for key in TASK_REQUIRED:
                if body.get(key) is None:
                    return f"body.{key}: Field required"
        problem = _type_problem(body, TASK_TYPES)
        if problem:
            return problem
        configs = body.get("tool_configs") or {}
        if any(not isinstance(config, dict) for config in configs.values()):
            return "body.tool_configs: Input should be a valid dictionary"
        return _type_problem(body.get("config") or {}, TASK_CONFIG_TYPES, "body.config")

    def _tasks(self, method: str, parts: list[str], body: Any) -> httpx.Response:
        if method == "GET" and len(parts) == 1:
            return httpx.Response(200, json=list(self.tasks.values()))
        if method == "POST":
            problem = self._task_problem(body, create=True)
            if problem:
                return _error(422, problem)
            agent_id = body.get("agent_id")
            if agent_id and agent_id not in self.agents:
                return _error(400, "agent_id names no agent")  # the foreign key
            row_id = self.new_id()
            sent = {k: v for k, v in body.items() if v is not None}
            self.tasks[row_id] = {
                "id": row_id,
                **json.loads(json.dumps(TASK_DEFAULTS)),
                **sent,
            }
            return httpx.Response(201, json=self.tasks[row_id])
        row_id = parts[1]
        if row_id not in self.tasks:
            return _error(404, "Task not found")
        if method == "GET":
            return httpx.Response(200, json=self.tasks[row_id])
        if method == "DELETE":
            del self.tasks[row_id]
            return httpx.Response(204)
        problem = self._task_problem(body, create=False)
        if problem:
            return _error(422, problem)
        if body.get("agent_id") and body["agent_id"] not in self.agents:
            return _error(400, "agent_id names no agent")
        for key, value in body.items():
            if key == "agent_id" and value == "":
                continue  # "" means "not sent", never "no agent"
            if value is not None or key in TASK_NULL_CLEARS:
                self.tasks[row_id][key] = value  # a sent config replaces the old
        return httpx.Response(200, json=self.tasks[row_id])

    # ------------------------------------------------------------------ crews

    def _crews(
        self, method: str, parts: list[str], body: Any, request: httpx.Request
    ) -> httpx.Response:
        if len(parts) == 1 and method == "GET":
            return httpx.Response(200, json=list(self.crews.values()))
        if len(parts) == 1 and method == "POST":
            problem = self._canvas_problem(body)
            if problem:
                return _error(422, problem)
            same = next(
                (c for c in self.crews.values() if c["name"] == body["name"]), None
            )
            if same and request.url.params.get("overwrite") != "true":
                return _error(
                    409, f"A crew with the name '{body['name']}' already exists."
                )
            crew_id = same["id"] if same else self.new_id()
            self.crews[crew_id] = {"id": crew_id, **self._stored_crew(body)}
            self._sync_task_rows(self.crews[crew_id])
            return httpx.Response(201, json=self.crews[crew_id])
        if len(parts) == 3 and parts[2] == "run" and method == "POST":
            return self._run_crew(parts[1], body)
        return _error(404, f"no route {method} /{'/'.join(parts)}")

    def _run_crew(self, crew_id: str, body: Any) -> httpx.Response:
        if not _is_uuid(crew_id):
            return _error(422, "crew_id: Input should be a valid UUID")
        body = body or {}
        unknown = sorted(set(body) - RUN_BODY_KEYS)
        if unknown:
            return _error(422, f"body.{unknown[0]}: Extra inputs are not permitted")
        if not isinstance(body.get("inputs", {}), dict):
            return _error(422, "body.inputs: Input should be a valid dictionary")
        if crew_id not in self.crews:
            return _error(404, "Crew not found")
        reserved = sorted(k for k in body.get("inputs", {}) if k in ENGINE_INPUT_KEYS)
        if reserved:
            return _error(
                400, f"These inputs are engine settings: {', '.join(reserved)}."
            )
        problem = self._whole_crew_problem(self.crews[crew_id])
        if problem:
            return _error(400, problem)
        self.runs.append({"crew_id": crew_id, **body})
        run_id = f"run-crew-{len(self.runs)}"
        self.run_crews[run_id] = self.crews[crew_id]["name"]
        self.running += 1
        self.most_running = max(self.most_running, self.running)
        return httpx.Response(200, json={"execution_id": run_id, "status": "RUNNING"})

    def _whole_crew_problem(self, crew: dict) -> str | None:
        """Why the crew cannot be run as saved, as the run route would say."""
        for kind, ids, store in (
            ("agent", crew.get("agent_ids") or [], self.agents),
            ("task", crew.get("task_ids") or [], self.tasks),
        ):
            if not ids:
                return f"Crew '{crew['name']}' cannot be run: it has no {kind}."
            gone = [row_id for row_id in ids if row_id not in store]
            if gone:
                return f"Crew '{crew['name']}' cannot be run as it is saved: {kind} {gone[0]} no longer exists."
            names = [store[row_id].get("name") for row_id in ids]
            if len(set(names)) != len(names):
                return f"Crew '{crew['name']}' cannot be run as it is saved: two {kind}s share a name."
        return None

    @staticmethod
    def _canvas_problem(body: dict) -> str | None:
        for node in body.get("nodes") or []:
            for key in ("id", "type", "position", "data"):
                if key not in node:
                    return f"body.nodes.{key}: Field required"
            position = node["position"]
            if not isinstance(position, dict) or any(
                isinstance(position.get(axis), bool)
                or not isinstance(position.get(axis), (int, float))
                for axis in ("x", "y")
            ):
                return "body.nodes.position: Input should be a valid number"
            if not isinstance(node["data"].get("label"), str):
                return "body.nodes.data.label: Field required"
        for edge in body.get("edges") or []:
            for key in ("source", "target", "id"):
                if not isinstance(edge.get(key), str):
                    return f"body.edges.{key}: Input should be a valid string"
        return None

    @staticmethod
    def _stored_crew(body: dict) -> dict:
        nodes = [
            {
                **node,
                "data": {k: v for k, v in node["data"].items() if k in NODE_DATA_KEYS},
            }
            for node in body.get("nodes") or []
        ]
        return {**body, "nodes": nodes}

    def _sync_task_rows(self, crew: dict) -> None:
        """Saving a crew writes each task node's tool configuration to its row."""
        for node in crew["nodes"]:
            row = self.tasks.get(str(node["data"].get("taskId")))
            if row is not None and node["data"].get("tool_configs") is not None:
                row["tool_configs"] = node["data"]["tool_configs"]

    # ------------------------------------------------------------------ flows

    def _flows(self, method: str, parts: list[str], body: Any) -> httpx.Response:
        if len(parts) == 1 and method == "GET":
            return httpx.Response(200, json=list(self.flows.values()))
        if len(parts) == 1 and method == "POST":
            if body.get("crew_id") and not _is_uuid(str(body["crew_id"])):
                return _error(422, "body.crew_id: Input should be a valid UUID")
            flow_id = self.new_id()
            self.flows[flow_id] = {"id": flow_id, **body}
            return httpx.Response(201, json=self.flows[flow_id])
        if method == "PUT":
            if not _is_uuid(parts[1]):
                return _error(422, "flow_id: Input should be a valid UUID")
            if parts[1] not in self.flows:
                return _error(404, "Flow not found")
            self.flows[parts[1]].update(body)
            return httpx.Response(200, json=self.flows[parts[1]])
        return _error(404, f"no route {method} /{'/'.join(parts)}")

    # ------------------------------------------------------------------- runs

    def _executions(self, method: str, parts: list[str]) -> httpx.Response:
        if len(parts) == 1 and method == "POST":
            return httpx.Response(
                200, json={"execution_id": "run-flow-1", "status": "RUNNING"}
            )
        run_id = parts[1]
        failed = self.run_crews.get(run_id) in self.failing_crews
        if parts[-1] == "status" and failed:
            self.current_status = "FAILED"
            return httpx.Response(
                200, json={"execution_id": run_id, "status": "FAILED"}
            )
        if parts[-1] == "status":
            entry = self.statuses.pop(0) if len(self.statuses) > 1 else self.statuses[0]
            if isinstance(entry, BaseException):
                raise entry
            if isinstance(entry, httpx.Response):
                return entry
            self.current_status = str(entry).upper()
            return httpx.Response(200, json={"execution_id": run_id, "status": entry})
        if parts[-1] == "stop":
            self.stop_requests.append(run_id)
            if self.current_status not in STOPPABLE:
                return httpx.Response(
                    200,
                    json={
                        "execution_id": run_id,
                        "status": self.current_status,
                        "message": "Execution is not running",
                    },
                )
            self.stopped.append(run_id)
            return httpx.Response(
                200, json={"execution_id": run_id, "status": "STOPPING"}
            )
        if run_id in self.run_crews:
            self.running -= 1  # the record is read once, when the run has ended
        if failed:
            return httpx.Response(
                200,
                json={
                    "execution_id": run_id,
                    "status": "FAILED",
                    "error": "Failed to prepare crew",
                },
            )
        return httpx.Response(
            200,
            json={
                "execution_id": run_id,
                "status": self.current_status,
                "result": {"ok": 1},
            },
        )

    def _hitl(self, parts: list[str]) -> httpx.Response:
        if parts[1] == "execution":
            pending = self.pending_approval
            return httpx.Response(
                200,
                json={
                    "has_pending_approval": bool(pending),
                    "pending_approval": pending,
                },
            )
        approval_id = int(parts[2])
        if approval_id in self.decided:
            return _error(409, f"Approval {approval_id} already processed")
        pending = self.pending_approval
        if not pending or pending.get("id") != approval_id:
            return _error(404, f"Approval {approval_id} not found")
        self.decided.add(approval_id)
        self.approved.append(approval_id)
        self.pending_approval = None
        return httpx.Response(200, json={"success": True})

    def _traces(self, parts: list[str], request: httpx.Request) -> httpx.Response:
        limit = int(request.url.params.get("limit", 100))
        offset = int(request.url.params.get("offset", 0))
        return httpx.Response(
            200,
            json={
                "job_id": parts[-1],
                "traces": self.trace_rows[offset : offset + limit],
            },
        )
