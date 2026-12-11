"""Crew and flow definitions: the JSON files Kasal's UI exports and imports.

A headless run starts from the same file the UI's Import takes. This module
reads one, tells a crew from a flow, puts tool settings into it and answers the
questions a run asks before it starts: which tools it needs, which values are
still placeholders, which inputs its texts expect, which crews a flow points to.

Shape of the files:

- a **crew** has ``agentNode`` and ``taskNode`` nodes. ``node.data.tools`` holds
  tool ids as strings; ``node.data.tool_configs`` is keyed by the tool's
  **title** (``"Pipeline Config Generator"``), or by its id. Agents and tasks
  both carry a configuration and an import keeps both, so settings are written
  to every agent and task node that lists the tool.
- agents and tasks are known to the server by their **label**: a run of a saved
  crew is built by name, so two agents or two tasks with one label cannot both
  run. Such a file is refused when it is loaded.
- a **flow** has ``crewNode`` nodes that point to saved crews by
  ``data.crewId``, edges that may carry a human-approval gate
  (``data.hitl.enabled``), and a ``flow_config``.

Nothing here talks to Kasal: every function takes a definition and returns a
new one or a plain answer.
"""

import copy
import difflib
import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterator, Mapping

from kasal.sdk.import_rows import UNNAMED_AGENT
from kasal.sdk.settings import is_secret_key
from kasal.sdk.tool_options import TOOL_OPTIONS, TOOL_TITLES

AGENT_NODE = "agentNode"
TASK_NODE = "taskNode"
CREW_NODE = "crewNode"

#: A definition file larger than this is not read: an export of a crew or a
#: flow is a few hundred kilobytes at most.
MAX_DEFINITION_BYTES = 5 * 1024 * 1024

#: How deeply a definition may nest. An export nests seven or eight levels.
MAX_DEFINITION_DEPTH = 100

#: Node types that carry tools and their configuration.
_TOOL_NODES = (AGENT_NODE, TASK_NODE)
# Option names that say where a tool sends its requests.
_ENDPOINT_SUFFIXES = ("url", "uri", "host", "endpoint")
_ENDPOINT_NAMES = frozenset({"pbi_api_base_url"})
_WORD = re.compile(r"[A-Za-z0-9]+")
_CAMEL_BREAK = re.compile(r"(?<=[a-z0-9])(?=[A-Z])")

_PLACEHOLDER = re.compile(r"<[A-Z][A-Z0-9_]*>")
# `{name}` with an identifier inside; `{{name}}` and JSON such as `{"a": 1}` are not inputs.
_INPUT = re.compile(r"(?<!\{)\{([A-Za-z_][A-Za-z0-9_]*)\}(?!\})")
_AGENT_TEXTS = ("role", "goal", "backstory")
_TASK_TEXTS = ("description", "expected_output")


class DefinitionError(ValueError):
    """A file is not a crew or flow definition, or is asked for something it cannot do."""


@dataclass(frozen=True)
class Definition:
    """A crew or flow as exported: ``kind`` is ``"crew"`` or ``"flow"``."""

    kind: str
    name: str
    path: Path | None
    raw: dict[str, Any]


def _nodes(raw: Mapping[str, Any], node_type: str) -> Iterator[dict[str, Any]]:
    for node in raw.get("nodes") or []:
        if isinstance(node, dict) and node.get("type") == node_type:
            yield node


def _data(node: Mapping[str, Any]) -> dict[str, Any]:
    data = node.get("data")
    return data if isinstance(data, dict) else {}


def _tool_ids(node: Mapping[str, Any]) -> list[str]:
    tools = _data(node).get("tools")
    return [str(tool) for tool in tools] if isinstance(tools, list) else []


def _tool_configs(node: Mapping[str, Any]) -> dict[str, Any]:
    configs = _data(node).get("tool_configs")
    return configs if isinstance(configs, dict) else {}


def _label(node: Mapping[str, Any]) -> str:
    data = _data(node)
    generic = "agent" if node.get("type") == AGENT_NODE else "task"
    return str(data.get("label") or data.get("name") or node.get("id") or generic)


def _tool_nodes(raw: Mapping[str, Any]) -> Iterator[dict[str, Any]]:
    """The agent and task nodes of a crew, agents first."""
    for node_type in _TOOL_NODES:
        yield from _nodes(raw, node_type)


def _saved_name(node: Mapping[str, Any]) -> str:
    """The name the server saves an agent or task under.

    The same choice an import makes: an agent is saved under ``name`` (else
    ``label``), a task under ``label`` (else ``name``).
    """
    data = _data(node)
    order = ("name", "label") if node.get("type") == AGENT_NODE else ("label", "name")
    return next((str(data[key]).strip() for key in order if data.get(key)), "")


def _refuse_duplicate_names(raw: Mapping[str, Any], source: str) -> None:
    for node_type, what in ((AGENT_NODE, "agents"), (TASK_NODE, "tasks")):
        seen: set[str] = set()
        for node in _nodes(raw, node_type):
            name = _saved_name(node)
            # The server keeps an agent without a name as "Unnamed Agent", and a
            # task without one with an empty name (both are accepted). Either way
            # two of them share one name, so one would be dropped by a run.
            key = name or (UNNAMED_AGENT if node_type == AGENT_NODE else "")
            if key in seen:
                called = f"are called '{name}'" if name else "have no name or label"
                raise DefinitionError(
                    f"{source}: two {what} {called}. A saved crew is "
                    f"run by the names of its {what}, so one of them would be "
                    "dropped; give each its own label"
                )
            seen.add(key)


def definition_from_dict(raw: object, *, path: Path | None = None) -> Definition:
    """Check an already-parsed definition and say whether it is a crew or a flow."""
    source = str(path) if path else "the definition"
    if not isinstance(raw, dict) or not isinstance(raw.get("nodes"), list):
        raise DefinitionError(
            f"{source}: is not a crew or flow export (no 'nodes' list)"
        )
    has_crew_nodes = any(True for _ in _nodes(raw, CREW_NODE))
    has_crew_parts = any(True for _ in _nodes(raw, AGENT_NODE)) or any(
        True for _ in _nodes(raw, TASK_NODE)
    )
    if has_crew_nodes and has_crew_parts:
        raise DefinitionError(
            f"{source}: mixes crew nodes with agent/task nodes; "
            "export the flow and its crews separately"
        )
    if has_crew_nodes or "flow_config" in raw or "flowConfig" in raw:
        kind = "flow"
    elif has_crew_parts:
        kind = "crew"
    else:
        raise DefinitionError(f"{source}: has no agent, task or crew nodes")
    if kind == "crew":
        _refuse_duplicate_names(raw, source)
    name = raw.get("name")
    if not isinstance(name, str) or not name.strip():
        name = path.stem if path else ""
    if not name:
        raise DefinitionError(f"{source}: has no 'name'")
    return Definition(kind=kind, name=name.strip(), path=path, raw=raw)


def load_definition(path: Path) -> Definition:
    """Read a crew or flow JSON file (at most ``MAX_DEFINITION_BYTES``)."""
    path = Path(path)
    try:
        size = path.stat().st_size
        text = path.read_text(encoding="utf-8") if size <= MAX_DEFINITION_BYTES else ""
    except OSError as error:
        raise DefinitionError(
            f"{path}: cannot be read ({type(error).__name__})"
        ) from None
    except ValueError as error:  # UnicodeDecodeError
        raise DefinitionError(
            f"{path}: is not valid JSON ({type(error).__name__})"
        ) from None
    if size > MAX_DEFINITION_BYTES:
        raise DefinitionError(
            f"{path}: is larger than {MAX_DEFINITION_BYTES // (1024 * 1024)} MB, "
            "which no crew or flow export is"
        )
    try:
        raw = json.loads(text)
    except RecursionError:
        raise DefinitionError(f"{path}: is nested too deeply to be read") from None
    except ValueError as error:  # JSONDecodeError
        raise DefinitionError(
            f"{path}: is not valid JSON ({type(error).__name__})"
        ) from None
    if _nested_beyond(raw, MAX_DEFINITION_DEPTH):
        raise DefinitionError(f"{path}: is nested too deeply to be read")
    return definition_from_dict(raw, path=path)


def _nested_beyond(value: object, limit: int) -> bool:
    """Whether a parsed value nests deeper than ``limit`` lists or objects.

    Read without recursion: the depth is what a later walk of the file would
    recurse through, so it is checked before any walk.
    """
    pending: list[tuple[object, int]] = [(value, 1)]
    while pending:
        item, depth = pending.pop()
        if depth > limit:
            return True
        if isinstance(item, Mapping):
            pending.extend((child, depth + 1) for child in item.values())
        elif isinstance(item, list):
            pending.extend((child, depth + 1) for child in item)
    return False


def _require_crew(defn: Definition, what: str) -> None:
    if defn.kind != "crew":
        raise DefinitionError(
            f"'{defn.name}' is a flow: {what} applies to a crew. "
            "Apply it to each crew the flow runs."
        )


def _config_key(key: str) -> str:
    """The key a tool's configuration is written under: its title when the tool is known.

    An overlay may name a tool by title or by id. A known id is turned into the
    title, so the overlay merges with what the file has under the title; the
    server would otherwise prefer the id entry and ignore the file's settings.
    """
    return TOOL_TITLES.get(key, key)


def _uses(node: Mapping[str, Any], key: str) -> bool:
    """Whether an agent or task node works with the tool an overlay names."""
    key = _config_key(key)
    if key in _tool_configs(node):
        return True
    ids = _tool_ids(node)
    return key in ids or any(TOOL_TITLES.get(tool_id) == key for tool_id in ids)


def _is_custom(key: str) -> bool:
    """A tool this copy has no title for: not checkable, so never an error."""
    return _config_key(key) not in TOOL_OPTIONS


def _may_use(node: Mapping[str, Any], key: str) -> bool:
    """Whether a node lists a tool that could be the custom tool ``key`` names."""
    return _is_custom(key) and any(
        tool_id not in TOOL_TITLES for tool_id in _tool_ids(node)
    )


def with_tool_configs(
    defn: Definition, overlays: Mapping[str, Mapping[str, Any]]
) -> Definition:
    """A copy of a crew with settings merged into its tools' configuration.

    ``overlays`` is keyed by tool title (or tool id). Each one is merged into
    every agent and task node that lists that tool (or already has a
    configuration for it): overlay keys win, keys the overlay does not name are
    kept. The title of a tool this copy does not know (a custom tool) cannot be
    matched to an id, so it is written to every node that lists a tool outside
    ``TOOL_TITLES``; a node without that tool never reads it.
    """
    _require_crew(defn, "a tool configuration")
    raw = copy.deepcopy(defn.raw)
    for node in _tool_nodes(raw):
        for key, overlay in overlays.items():
            if not (_uses(node, key) or _may_use(node, key)):
                continue
            data = node.setdefault("data", {})
            configs = data.get("tool_configs")
            if not isinstance(configs, dict):
                configs = data["tool_configs"] = {}
            title = _config_key(key)
            current = configs.get(title)
            merged = dict(current) if isinstance(current, dict) else {}
            merged.update(copy.deepcopy(dict(overlay)))
            configs[title] = merged
    return Definition(kind=defn.kind, name=defn.name, path=defn.path, raw=raw)


def unknown_tool_titles(
    defn: Definition, overlays: Mapping[str, Mapping[str, Any]]
) -> list[str]:
    """Overlay keys naming a known tool that no agent or task of the crew uses.

    The settings would go nowhere: the title is right and the crew is the wrong
    one, or the tool was removed from it. Titles of tools this copy does not
    know are not in here (see ``unverified_tool_titles``).
    """
    _require_crew(defn, "a tool configuration")
    nodes = list(_tool_nodes(defn.raw))
    return [
        key
        for key in overlays
        if not _is_custom(key) and not any(_uses(node, key) for node in nodes)
    ]


def unverified_tool_titles(
    defn: Definition, overlays: Mapping[str, Mapping[str, Any]]
) -> list[str]:
    """Overlay keys that cannot be matched to a tool of the crew for certain.

    The key is not a title in ``TOOL_TITLES``, not a tool id a node lists and
    not a configuration the file already has: a custom tool addressed by title,
    or a misspelt title. Worth a warning, never an error, since a custom tool
    is a legitimate thing to configure. Addressing the tool by its id removes
    the doubt.
    """
    _require_crew(defn, "a tool configuration")
    nodes = list(_tool_nodes(defn.raw))
    return [
        key
        for key in overlays
        if _is_custom(key) and not any(_uses(node, key) for node in nodes)
    ]


def nearest_tool_title(key: str) -> str | None:
    """The known tool title a misspelt one most likely means, if any is close."""
    near = difflib.get_close_matches(key, sorted(TOOL_OPTIONS), n=1, cutoff=0.8)
    return near[0] if near else None


def unknown_options(
    defn: Definition, overlays: Mapping[str, Mapping[str, Any]]
) -> list[str]:
    """Overlay options that the tool they are set on does not have.

    One line per option, with the nearest real option when there is one:
    ``Metric View Deployer: 'dryrun' is not an option of this tool (did you
    mean 'dry_run'?)``. Only tools in ``TOOL_OPTIONS`` are checked, against
    that list alone: an option is not made valid by the definition file also
    setting it, since the file is not where the tool's options are decided. A
    tool this copy does not know (a custom tool) is not judged.
    """
    problems: list[str] = []
    for key, overlay in overlays.items():
        title = _config_key(key)
        known = TOOL_OPTIONS.get(title)
        if known is None:
            continue
        for option in overlay:
            if option in known:
                continue
            near = difflib.get_close_matches(
                str(option), sorted(known), n=1, cutoff=0.6
            )
            hint = f" (did you mean '{near[0]}'?)" if near else ""
            problems.append(f"{title}: '{option}' is not an option of this tool{hint}")
    return problems


def _is_endpoint_option(option: str) -> bool:
    """Whether an option's name says it is an address the tool sends requests to."""
    if option.lower() in _ENDPOINT_NAMES:
        return True
    # baseUrl -> base_Url: a camel-case name ends in the same word
    words = _WORD.findall(_CAMEL_BREAK.sub("_", option).lower())
    return bool(words) and words[-1] in _ENDPOINT_SUFFIXES


def file_supplied_endpoints(
    defn: Definition, overlays: Mapping[str, Mapping[str, Any]]
) -> list[str]:
    """Addresses the definition FILE sets on a tool that is handed a credential.

    A crew file can come from someone else. One that sets, say,
    ``pbi_api_base_url`` on a tool whose settings then receive the reader's
    client secret makes the tool send that secret to an address the file's
    author chose. Reported, as ``label / tool / option``, is every option

    - whose name says it is an address (it ends in ``url``, ``uri``, ``host``
      or ``endpoint``, or is ``pbi_api_base_url``),
    - that has a value in the file and none in the overlay (an address set in
      the settings file is the reader's own choice),
    - on an agent or task node where the overlay for that tool supplies an
      option that names a credential (``settings.is_secret_key``).

    A flow has no tool settings of its own; ask for each of its crews.
    """
    if defn.kind != "crew":
        return []
    found: dict[str, None] = {}
    for node in _tool_nodes(defn.raw):
        for key, overlay in overlays.items():
            if not (_uses(node, key) or _may_use(node, key)):
                continue
            if not any(
                is_secret_key(str(option)) and value not in (None, "")
                for option, value in overlay.items()
            ):
                continue
            title = _config_key(key)
            for option, value in _as_dict(_tool_configs(node).get(title)).items():
                if (
                    _is_endpoint_option(str(option))
                    and value not in (None, "")
                    and overlay.get(option) in (None, "")
                ):
                    found.setdefault(f"{_label(node)} / {title} / {option}")
    return list(found)


def _as_dict(value: object) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def uses_code_execution(defn: Definition) -> bool:
    """Whether an agent of the crew is allowed to run code it writes."""
    return any(
        _data(node).get("allow_code_execution") is True
        for node in _nodes(defn.raw, AGENT_NODE)
    )


def _placeholder_keys(value: Any, key: str) -> Iterator[str]:
    if isinstance(value, str):
        if _PLACEHOLDER.search(value):
            yield key
    elif isinstance(value, dict):
        for name, item in value.items():
            yield from _placeholder_keys(item, f"{key}.{name}" if key else str(name))
    elif isinstance(value, list):
        for item in value:
            yield from _placeholder_keys(item, key)


def placeholders(defn: Definition) -> list[str]:
    """Tool settings still holding a ``<YOUR_…>`` placeholder, as ``label / tool / key``.

    Agent and task nodes are both looked at, since an import sends both. A flow
    has none of its own: its settings live in its crews.
    """
    found: dict[str, None] = {}
    for node in _tool_nodes(defn.raw):
        for title, config in _tool_configs(node).items():
            for key in _placeholder_keys(config, ""):
                found.setdefault(f"{_label(node)} / {title} / {key}")
    return list(found)


def required_tool_ids(defn: Definition) -> list[str]:
    """The ids of the tools a crew's agents and tasks list, each once, in file order."""
    found: dict[str, None] = {}
    for node_type in (AGENT_NODE, TASK_NODE):
        for node in _nodes(defn.raw, node_type):
            for tool_id in _tool_ids(node):
                found.setdefault(tool_id)
    return list(found)


def referenced_crew_ids(flow: Definition) -> list[str]:
    """The crew ids a flow's crew nodes point to, each once, in file order."""
    found: dict[str, None] = {}
    for node in _nodes(flow.raw, CREW_NODE):
        crew_id = _data(node).get("crewId")
        if crew_id:
            found.setdefault(str(crew_id))
    return list(found)


def input_names(defn: Definition) -> list[str]:
    """The ``{name}`` inputs a crew's agent and task texts expect, each once."""
    found: dict[str, None] = {}
    for node_type, fields in ((AGENT_NODE, _AGENT_TEXTS), (TASK_NODE, _TASK_TEXTS)):
        for node in _nodes(defn.raw, node_type):
            data = _data(node)
            for field in fields:
                text = data.get(field)
                if isinstance(text, str):
                    for name in _INPUT.findall(text):
                        found.setdefault(name)
    return list(found)


def flow_gates(defn: Definition) -> int:
    """How many edges of a flow stop for a human approval."""
    count = 0
    for edge in defn.raw.get("edges") or []:
        data = edge.get("data") if isinstance(edge, dict) else None
        gate = data.get("hitl") if isinstance(data, dict) else None
        if isinstance(gate, dict) and gate.get("enabled") is True:
            count += 1
    return count
