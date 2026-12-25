"""The steps CrewPreparation applies to each task configuration.

``CrewPreparation._create_tasks`` builds one Task per configured task. Around the
build it rewrites each configuration: the first task may get the knowledge-search
nudge, context references are set aside for a second pass, and the crew's process
decides whether the task runs async. These functions are those steps, over plain
dicts. Nothing here imports the engine, opens a session or logs, so the crew
subprocess loads this module at no cost and each step is tested on its own.

A configuration is JSON-shaped, so its values are typed ``object`` and narrowed
where they are read: a malformed value is skipped rather than raised on.
"""

from typing import (
    Dict,
    List,
    Mapping,
    MutableMapping,
    Optional,
    Protocol,
    Sequence,
    TypeVar,
    Union,
)

#: The knowledge-search tool, by name and by the id the tool seeder gives it.
KNOWLEDGE_TOOL = "DatabricksKnowledgeSearchTool"
KNOWLEDGE_TOOL_SEED_ID = "36"

#: The prefix the UI puts before a task id in a context reference.
_UI_TASK_PREFIX = "task_"

#: A task configuration, as the crew configuration holds it.
TaskConfig = MutableMapping[str, object]

#: A tool reference in a task's ``tools``: a numeric id or a tool name.
ToolRef = Union[str, int]

_Task = TypeVar("_Task")


class WiredTask(Protocol):
    """The part of a built Task that the wiring reads and sets, on either engine."""

    agent: object
    description: str
    async_execution: bool
    context: Optional[List["WiredTask"]]


def task_tool_refs(task_config: Mapping[str, object]) -> List[ToolRef]:
    """The tool ids and names a task lists (``_original_tools`` when ``tools`` is empty)."""
    tools = task_config.get("tools") or task_config.get("_original_tools") or []
    if not isinstance(tools, list):
        return []
    return [tool for tool in tools if isinstance(tool, (str, int))]


def has_knowledge_tool(
    task_tools: Sequence[ToolRef], resolved_names: Sequence[str]
) -> bool:
    """Whether a task lists the knowledge-search tool, by name or by any id.

    ``resolved_names`` are the tool service's names for ``task_tools``. A crew the
    dispatcher generated can reference a duplicate tool row (an id such as 83),
    and its resolved name is the only way to recognise it.
    """
    return (
        KNOWLEDGE_TOOL in resolved_names
        or KNOWLEDGE_TOOL in task_tools
        or KNOWLEDGE_TOOL_SEED_ID in [str(tool) for tool in task_tools]
    )


def _source_filename(source: object) -> Optional[str]:
    """The file a knowledge source names, in ``fileInfo`` or else ``metadata``."""
    if not isinstance(source, Mapping):
        return None
    for key in ("fileInfo", "metadata"):
        section = source.get(key)
        if isinstance(section, Mapping) and section.get("filename"):
            return str(section["filename"])
    return None


def knowledge_files(
    agent_configs: Sequence[Mapping[str, object]], agent_ref: object
) -> List[str]:
    """The files in the knowledge sources of the agent a task names.

    The agent is matched by id or by role, as a task may reference either. When
    none matches, the first agent's sources are used.
    """
    agent = next(
        (
            cfg
            for cfg in agent_configs
            if agent_ref in (cfg.get("id", ""), cfg.get("role", ""))
        ),
        agent_configs[0] if agent_configs else {},
    )
    sources = agent.get("knowledge_sources")
    if not isinstance(sources, list):
        return []
    names = (_source_filename(source) for source in sources)
    return [name for name in names if name]


def knowledge_nudge(files: Sequence[str]) -> str:
    """The instruction that makes the agent search the knowledge base first.

    The "already uploaded, do NOT ask for paths" wording matters on the chat
    path, where the generated agent has no knowledge sources and ``files`` is
    empty: without it, weaker models ask the user for file paths instead of
    calling the tool.
    """
    files_info = ""
    if files:
        listing = "\n".join(f"  - {name}" for name in files)
        files_info = f"\n\n**Available Knowledge Files:**\n{listing}\n"
    return (
        "**CRITICAL INSTRUCTION**: You MUST call the DatabricksKnowledgeSearchTool BEFORE answering. "
        f"{files_info}"
        "The user's documents are ALREADY uploaded and indexed in the knowledge base — "
        "you do NOT need file paths and you MUST NOT ask the user to provide any files or paths. "
        "Call DatabricksKnowledgeSearchTool with a search query derived from the request, read the "
        "retrieved passages, then base your answer ONLY on that retrieved content and cite the specific "
        "passages. DO NOT answer from your own knowledge and DO NOT proceed without calling this tool first.\n\n"
    )


def prepend_knowledge_nudge(task_config: TaskConfig, files: Sequence[str]) -> bool:
    """Put the nudge before the task's description, once. True when it was added."""
    nudge = knowledge_nudge(files)
    description = task_config.get("description")
    if not isinstance(description, str):
        description = ""
    if nudge.strip() in description:
        return False
    task_config["description"] = f"{nudge}{description}"
    return True


def context_refs(value: object) -> Optional[List[str]]:
    """The task references a ``context`` value holds, or None when it holds none.

    The UI sends a list of ids, a single id, or ``{"task_ids": [...]}``. Every
    reference comes back as a string, since that is what the tasks are keyed by.
    """
    if isinstance(value, Mapping):
        value = value.get("task_ids")
    if isinstance(value, str):
        return [value] if value.strip() else None
    if isinstance(value, list) and value:
        return [str(item) for item in value]
    return None


def take_context(task_config: TaskConfig, multi_task: bool) -> Optional[List[str]]:
    """Remove ``context`` from a task configuration, keeping its references.

    The references go to ``_context_refs``; the second pass resolves them to
    Task objects once every task exists. A crew with one task has nothing to
    reference, so its context is dropped. Returns the references kept.
    """
    if "context" not in task_config:
        return None
    value = task_config.pop("context")
    refs = context_refs(value) if multi_task else None
    if refs:
        task_config["_context_refs"] = refs
    return refs


def saved_context_refs(task_config: Mapping[str, object]) -> Optional[List[str]]:
    """The references :func:`take_context` kept, or None when the task has none."""
    refs = task_config.get("_context_refs")
    if refs is None:
        return None
    return [str(ref) for ref in refs] if isinstance(refs, list) else []


def crew_process(config: Mapping[str, object]) -> str:
    """The crew's process in lower case, or "" when the crew names none."""
    crew = config.get("crew")
    process = crew.get("process") if isinstance(crew, Mapping) else None
    return str(process or "").lower()


def runs_async(task_config: Mapping[str, object], process: str) -> bool:
    """Whether a task runs async: in a parallel crew, when it reads no other task.

    The crew's process is the only input. The task form used to carry its own
    Async Execution toggle, a second input for the same behaviour that could
    contradict the crew's process; a value stored from then is ignored.
    """
    return process == "parallel" and "_context_refs" not in task_config


def execution_name(config: Mapping[str, object]) -> Optional[str]:
    """The name a run's tasks are recorded under: its run name, else its id."""
    inputs = config.get("inputs")
    for value in (
        config.get("run_name"),
        inputs.get("run_name") if isinstance(inputs, Mapping) else None,
        config.get("execution_id"),
    ):
        if value:
            return str(value)
    return None


def find_task(ref: str, tasks_by_id: Dict[str, _Task]) -> Optional[_Task]:
    """The task a context reference names, with or without the UI's "task_" prefix."""
    task = tasks_by_id.get(ref)
    if task is None and ref.startswith(_UI_TASK_PREFIX):
        task = tasks_by_id.get(ref[len(_UI_TASK_PREFIX) :])
    return task
