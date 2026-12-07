"""The agent and task rows a crew file turns into: what is sent, checked first.

``kasal.sdk.imports`` decides which row holds which canvas node and in which
order the server is changed. This module is the other half: what a row's
request body holds. It makes no call.

Three rules:

- **The file decides and nothing is filled in on a new row.** A field the file
  does not set is not sent when a row is created; the server's default applies.
- **A re-import leaves nothing behind.** The server's update routes ignore a
  null, so a setting the file no longer has would keep the row's old value.
  An update therefore also sends, for each such field, the value that means
  "not set": the empty value, an explicit null where the route keeps one, or
  the value a new row would get (``AGENT_UPDATE_DEFAULTS``, pinned to the
  server's schema by a test). The fields in ``AGENT_NOT_CLEARABLE`` and
  ``TASK_NOT_CLEARABLE`` have no such value and keep what the row had.
- **Types are checked before the first call.** The server refuses a value of
  the wrong type with a 422, and by then an import may have changed other
  rows. ``check_types`` refuses it here, naming the node and the field and
  never the value (a tool configuration holds credentials).

``AGENT_FIELDS_SENT`` and its siblings say, for every field of the server's
create schemas, whether the import sends it; a test pins them to the schemas
so a field added on the server cannot be forgotten here.
"""

from __future__ import annotations

import copy
from typing import Any, Mapping, Sequence

AGENT_NODE = "agentNode"
TASK_NODE = "taskNode"

#: The name the server gives an agent that is created without one.
UNNAMED_AGENT = "Unnamed Agent"

# ---------------------------------------------------------------- field lists
#
# Every field of AgentCreate / TaskCreate / TaskConfig / CrewCreate is in
# exactly one of "sent" or "not sent" (with the reason).

#: Agent fields copied from the node's data under the same name.
_AGENT_COPIED = (
    "llm",
    "execution_effort",
    "temperature",
    "thinking_budget_tokens",
    "reasoning_effort",
    "skills",
    "tool_configs",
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
    "knowledge_sources",
    "inject_date",
    "date_format",
)
AGENT_FIELDS_SENT = frozenset(
    {"name", "role", "goal", "backstory", "tools", *_AGENT_COPIED}
)
AGENT_FIELDS_NOT_SENT: dict[str, str] = {
    "max_tokens": (
        "older canvases stamped the model catalogue's value (or 2000) onto every "
        "agent node, so a value in a file cannot be told from that stamp; the "
        "canvas run ignores it on node data for the same reason"
    ),
}
#: Agent overrides a re-import clears with an explicit null: the update route
#: keeps a null for exactly these and drops it for every other field.
#: ``max_tokens`` is never sent with a value (see above), so a re-import always
#: clears it, as a new row would have none.
AGENT_CLEARED_WITH_NULL = (
    "execution_effort",
    "temperature",
    "thinking_budget_tokens",
    "reasoning_effort",
    "max_tokens",
)
_AGENT_CLEARED_WITH_NULL = AGENT_CLEARED_WITH_NULL  # the name the pin test reads
#: What a new agent row holds for a field its file does not set. A re-import
#: sends these for the fields the file dropped, so the row ends up as a newly
#: created one would. ``allow_code_execution`` is in it on purpose: a row must
#: not keep code execution switched on once its file no longer asks for it.
AGENT_UPDATE_DEFAULTS: dict[str, Any] = {
    "tool_configs": {},
    "skills": [],
    "knowledge_sources": [],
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
    "inject_date": True,
    # A template is applied only when it is not empty.
    "system_template": "",
    "prompt_template": "",
    "response_template": "",
}
#: Agent fields a re-import cannot take back to "not set" through the API: the
#: update route drops a null, and no other value means "not set". The row keeps
#: what it had.
AGENT_NOT_CLEARABLE: dict[str, str] = {
    "llm": "a new row gets the installation's default model, which only the server knows",
    "function_calling_llm": "no value means 'none'",
    "max_execution_time": "no value means 'no limit of its own'",
    "embedder_config": "no value means 'the default embedder'",
    "date_format": "no value means 'the default format'",
}

#: Task settings copied from the node's ``config`` (or the node's data) into
#: the row's ``config``. The server mirrors the output, callback and guardrail
#: settings from there onto the row's own columns.
_TASK_CONFIG_COPIED = (
    "cache_response",
    "cache_ttl",
    "retry_on_fail",
    "guardrail_max_retries",
    "timeout",
    "priority",
    "error_handling",
    "output_file",
    "output_json",
    "output_pydantic",
    "callback",
    "callback_config",
    "human_input",
    "guardrail",
)
TASK_CONFIG_FIELDS_SENT = frozenset(
    {*_TASK_CONFIG_COPIED, "condition", "llm_guardrail", "markdown"}
)
TASK_FIELDS_SENT = frozenset(
    {
        "name",
        "description",
        "expected_output",
        "agent_id",
        "tools",
        "tool_configs",
        "async_execution",
        "context",
        "config",
        "markdown",
        "converter_cls",
    }
)
_IN_CONFIG = "sent inside config; the server mirrors config onto this column"
_IN_CONFIG_ONLY = (
    "sent inside config, which a run is given whole; the server does not "
    "mirror this one, so the row's own column keeps its default"
)
TASK_FIELDS_NOT_SENT: dict[str, str] = {
    "output_json": _IN_CONFIG,
    "output_pydantic": _IN_CONFIG,
    "output_file": _IN_CONFIG,
    "callback": _IN_CONFIG,
    "callback_config": _IN_CONFIG_ONLY,
    "human_input": _IN_CONFIG_ONLY,
    "guardrail": _IN_CONFIG,
    "llm_guardrail": _IN_CONFIG,
    "output": "what a run produced, not part of a definition",
}
#: Task fields a re-import clears with an explicit null (the update route keeps
#: a null for the guardrail; ``config`` is replaced as a whole and so needs none).
TASK_CLEARED_WITH_NULL = ("llm_guardrail",)
#: What a new task row holds for a field its file does not set.
#: ``human_input`` is the row's own column: a new row has it off whatever its
#: ``config`` says (the server does not mirror that one), so an update puts it
#: back to off.
TASK_UPDATE_DEFAULTS: dict[str, Any] = {
    "tool_configs": {},
    "async_execution": False,
    "markdown": False,
    "human_input": False,
}
TASK_NOT_CLEARABLE: dict[str, str] = {
    "agent_id": (
        "a task whose file names no agent keeps the agent its row had; the "
        "server reads an empty agent as 'not sent'"
    ),
    "converter_cls": "no value means 'none'",
    "callback_config": "no value means 'none' and the row's column is not mirrored",
}

#: Crew settings copied from the top level of the file.
_CREW_COPIED = (
    "process",
    "reasoning",
    "reasoning_llm",
    "reasoning_config",
    "manager_llm",
    "tool_configs",
    "memory",
    "verbose",
    "max_rpm",
)
CREW_FIELDS_SENT = frozenset(
    {"name", "agent_ids", "task_ids", "nodes", "edges", *_CREW_COPIED}
)

# ---------------------------------------------------------------------- types
#
# What the server's schemas accept (schemas/agent.py, schemas/task.py), so a
# wrong type is refused here and not as a 422 halfway through an import.

_INT, _BOOL, _STR, _DICT, _LIST = "int", "bool", "str", "dict", "list"
AGENT_FIELD_TYPES: dict[str, str] = {
    "llm": _STR,
    "temperature": _INT,
    "thinking_budget_tokens": _INT,
    "reasoning_effort": _STR,
    "skills": _LIST,
    "tool_configs": _DICT,
    "function_calling_llm": _STR,
    "max_iter": _INT,
    "max_rpm": _INT,
    "max_execution_time": _INT,
    "verbose": _BOOL,
    "allow_delegation": _BOOL,
    "cache": _BOOL,
    "memory": _BOOL,
    "embedder_config": _DICT,
    "system_template": _STR,
    "prompt_template": _STR,
    "response_template": _STR,
    "allow_code_execution": _BOOL,
    "code_execution_mode": _STR,
    "max_retry_limit": _INT,
    "use_system_prompt": _BOOL,
    "respect_context_window": _BOOL,
    "knowledge_sources": _LIST,
    "inject_date": _BOOL,
    "date_format": _STR,
}
TASK_CONFIG_FIELD_TYPES: dict[str, str] = {
    "cache_response": _BOOL,
    "cache_ttl": _INT,
    "retry_on_fail": _BOOL,
    "guardrail_max_retries": _INT,
    "timeout": _INT,
    "priority": _INT,
    "error_handling": _STR,
    "output_file": _STR,
    "output_json": _STR,
    "output_pydantic": _STR,
    "callback": _STR,
    "callback_config": _DICT,
    "human_input": _BOOL,
    "guardrail": _STR,
}
TASK_FIELD_TYPES: dict[str, str] = {
    "tool_configs": _DICT,
    "async_execution": _BOOL,
    "converter_cls": _STR,
}
#: Inclusive bounds the agent schema puts on a number.
AGENT_FIELD_BOUNDS: dict[str, tuple[int | None, int | None]] = {
    "temperature": (0, 100),
    "thinking_budget_tokens": (1024, None),
}
_KIND_WORDS = {
    _INT: "a whole number",
    _BOOL: "true or false",
    _STR: "text",
    _DICT: "an object",
    _LIST: "a list",
}


def _problem(where: str, field: str, kind: str, value: Any) -> Exception:
    from kasal.sdk.definitions import DefinitionError

    return DefinitionError(
        f"{where}: {field} must be {_KIND_WORDS[kind]}, the file has "
        f"{_describe(value)}. The server refuses the row otherwise."
    )


def _describe(value: Any) -> str:
    """What a value is, never the value: a setting can hold a credential."""
    if isinstance(value, bool):
        return "true or false"
    if isinstance(value, int):
        return "a whole number"
    if isinstance(value, float):
        return "a decimal number"
    if isinstance(value, str):
        return "text"
    if isinstance(value, Mapping):
        return "an object"
    if isinstance(value, (list, tuple)):
        return "a list"
    return type(value).__name__


def typed(where: str, field: str, kind: str, value: Any) -> Any:
    """``value`` as the server will read it, or a ``DefinitionError``.

    The server coerces the same way: text that is a whole number is a number,
    ``"true"`` / ``"false"`` are booleans (older canvases saved booleans as
    text), a decimal without a fraction is a whole number. Anything else of
    the wrong type is refused.
    """
    if kind == _INT:
        if isinstance(value, bool):
            raise _problem(where, field, kind, value)
        if isinstance(value, int):
            return value
        if isinstance(value, float) and value.is_integer():
            return int(value)
        if isinstance(value, str) and value.strip().lstrip("+-").isdigit():
            return int(value.strip())
        raise _problem(where, field, kind, value)
    if kind == _BOOL:
        if isinstance(value, bool):
            return value
        if isinstance(value, str) and value.strip().lower() in ("true", "false"):
            return value.strip().lower() == "true"
        raise _problem(where, field, kind, value)
    if kind == _STR:
        if isinstance(value, str):
            return value
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            return str(value)
        raise _problem(where, field, kind, value)
    if kind == _DICT:
        if isinstance(value, Mapping):
            return value
        raise _problem(where, field, kind, value)
    if isinstance(value, (list, tuple)):
        return list(value)
    raise _problem(where, field, kind, value)


def _bounded(where: str, field: str, value: int) -> int:
    from kasal.sdk.definitions import DefinitionError

    low, high = AGENT_FIELD_BOUNDS.get(field, (None, None))
    if (low is not None and value < low) or (high is not None and value > high):
        limits = (
            f"between {low} and {high}"
            if low is not None and high is not None
            else f"at least {low}" if low is not None else f"at most {high}"
        )
        raise DefinitionError(
            f"{where}: {field} must be {limits}. The server refuses the row otherwise."
        )
    return value


def _tool_configs(where: str, value: Any) -> dict[str, Any]:
    """A node's tool configurations: an object of objects, as the row needs."""
    configs = typed(where, "tool_configs", _DICT, value)
    for title, config in configs.items():
        if not isinstance(config, Mapping):
            raise _problem(where, f"tool_configs[{title!r}]", _DICT, config)
    return dict(configs)


# ---------------------------------------------------------------------- names


def _data(node: Mapping[str, Any]) -> Mapping[str, Any]:
    data = node.get("data")
    return data if isinstance(data, Mapping) else {}


def agent_name(data: Mapping[str, Any]) -> str:
    """The name an agent node's row gets (empty when the file gives none)."""
    return str(data.get("name") or data.get("label") or "").strip()


def task_name(data: Mapping[str, Any]) -> str:
    """The name a task node's row gets (empty when the file gives none)."""
    return str(data.get("label") or data.get("name") or "").strip()


def row_name(node: Mapping[str, Any]) -> str:
    """The name the server will know a node's row by.

    An agent without a name is created as ``Unnamed Agent``; that name is what
    a later import, and the run, will find it under.
    """
    if node.get("type") == AGENT_NODE:
        return agent_name(_data(node)) or UNNAMED_AGENT
    return task_name(_data(node))


def check_unique_names(nodes: Sequence[Mapping[str, Any]]) -> None:
    """Refuse a crew in which two agents, or two tasks, end up with one name.

    The server keys a run's agents and tasks by name: of two tasks with one
    name only the second would run, and two agents with one name would share
    the second one's tools and model. Nodes without a name count as well: the
    server names every such agent ``Unnamed Agent``, and two tasks without a
    name are both the empty name.

    Raises:
        DefinitionError: naming the names that occur twice and their node ids.
    """
    from kasal.sdk.definitions import DefinitionError

    for kind, node_type in (("agents", AGENT_NODE), ("tasks", TASK_NODE)):
        by_name: dict[str, list[str]] = {}
        for node in nodes:
            if node.get("type") == node_type:
                by_name.setdefault(row_name(node), []).append(str(node.get("id") or ""))
        twice = {name: ids for name, ids in by_name.items() if len(ids) > 1}
        if not twice:
            continue
        parts = [
            (
                f"{name!r} (nodes {', '.join(ids)})"
                if name
                else f"no name (nodes {', '.join(ids)})"
            )
            for name, ids in twice.items()
        ]
        raise DefinitionError(
            f"{kind} of the crew share a name: {'; '.join(parts)}. The server keys "
            f"a run's {kind} by name, so one of them would be lost. Give each a "
            "different label."
        )


# --------------------------------------------------------------------- bodies


def agent_body(data: Mapping[str, Any], where: str = "agent") -> dict[str, Any]:
    """The agent row of a canvas agent node: what the file sets, nothing more.

    ``role``, ``goal`` and ``backstory`` are required by the server and so are
    always sent. Every other field is sent only when the file gives it a
    value; the server's default applies otherwise.

    Raises:
        DefinitionError: a value has a type the server refuses.
    """
    body: dict[str, Any] = {
        "role": str(data.get("role") or ""),
        "goal": str(data.get("goal") or ""),
        "backstory": str(data.get("backstory") or ""),
        "tools": [str(tool) for tool in data.get("tools") or []],
    }
    name = agent_name(data)
    if name:
        body["name"] = name
    for key in _AGENT_COPIED:
        value = data.get(key)
        if value is None or value == "":
            continue
        if key == "tool_configs":
            value = _tool_configs(where, value)
        elif key in AGENT_FIELD_TYPES:
            value = typed(where, key, AGENT_FIELD_TYPES[key], value)
            if key in AGENT_FIELD_BOUNDS:
                value = _bounded(where, key, value)
        body[key] = value
    return body


def agent_update(body: Mapping[str, Any]) -> dict[str, Any]:
    """``body`` as an update that also clears what the file no longer sets.

    See the module docstring for how a field is cleared. The iteration limit
    is left out when the file sets an effort profile and no limit of its own:
    the server derives the limit from the profile, as it does on a new row.
    """
    update = dict(body)
    update.setdefault("name", UNNAMED_AGENT)
    for key, default in AGENT_UPDATE_DEFAULTS.items():
        if key == "max_iter" and body.get("execution_effort") is not None:
            continue
        update.setdefault(key, copy.deepcopy(default))
    for key in AGENT_CLEARED_WITH_NULL:
        update.setdefault(key, None)
    return update


def _task_config(data: Mapping[str, Any], where: str) -> dict[str, Any]:
    raw = data.get("config")
    config: Mapping[str, Any] = raw if isinstance(raw, Mapping) else {}
    result: dict[str, Any] = {}
    for key in _TASK_CONFIG_COPIED:
        value = config.get(key)
        if value is None:
            value = data.get(key)
        if value is not None:
            result[key] = typed(where, key, TASK_CONFIG_FIELD_TYPES[key], value)
    markdown = _markdown(config, data)
    if markdown is not None:
        result["markdown"] = markdown
    guardrail = config.get("llm_guardrail") or data.get("llm_guardrail")
    if isinstance(guardrail, Mapping) and guardrail.get("description"):
        result["llm_guardrail"] = dict(guardrail)
    if isinstance(config.get("condition"), Mapping):
        result["condition"] = dict(config["condition"])
    return result


def _markdown(config: Mapping[str, Any], data: Mapping[str, Any]) -> bool | None:
    """Whether the file asks for markdown; None when it does not say."""
    values = [
        v for v in (config.get("markdown"), data.get("markdown")) if v is not None
    ]
    if not values:
        return None
    return any(v in (True, "true") for v in values)


def task_body(
    data: Mapping[str, Any], agent_id: str | None, where: str = "task"
) -> dict[str, Any]:
    """The task row of a canvas task node: what the file sets, nothing more.

    ``context`` is not part of it: it names other tasks, whose ids are known
    only once every task of the crew has a row.

    Raises:
        DefinitionError: a value has a type the server refuses.
    """
    config = _task_config(data, where)
    body: dict[str, Any] = {
        "name": task_name(data),
        "description": str(data.get("description") or ""),
        "expected_output": str(data.get("expected_output") or ""),
        "tools": [str(tool) for tool in data.get("tools") or []],
        "config": config,
    }
    if agent_id:
        body["agent_id"] = agent_id
    if data.get("tool_configs"):
        body["tool_configs"] = _tool_configs(where, data["tool_configs"])
    if data.get("async_execution") is not None:
        body["async_execution"] = typed(
            where, "async_execution", _BOOL, data["async_execution"]
        )
    if "markdown" in config:
        body["markdown"] = config["markdown"]
    if data.get("converter_cls"):
        body["converter_cls"] = typed(
            where, "converter_cls", _STR, data["converter_cls"]
        )
    return body


def task_update(body: Mapping[str, Any], context: Sequence[str]) -> dict[str, Any]:
    """``body`` as an update that also clears what the file no longer sets.

    ``config`` is always sent and replaces the row's, which clears every
    setting inside it the file dropped. ``context`` is always sent, so a
    dependency the file dropped is dropped from the row as well.
    """
    update = dict(body)
    for key, default in TASK_UPDATE_DEFAULTS.items():
        update.setdefault(key, copy.deepcopy(default))
    update["context"] = list(context)
    if "llm_guardrail" not in (update.get("config") or {}):
        for key in TASK_CLEARED_WITH_NULL:
            update[key] = None
    return update


def check_types(nodes: Sequence[Mapping[str, Any]]) -> None:
    """Build every row body once, so a wrong type is refused before any call.

    Raises:
        DefinitionError: naming the node and the field.
    """
    for node in nodes:
        node_id = str(node.get("id") or "")
        if node.get("type") == AGENT_NODE:
            agent_body(_data(node), f"agent node {node_id!r}")
        elif node.get("type") == TASK_NODE:
            task_body(_data(node), None, f"task node {node_id!r}")
