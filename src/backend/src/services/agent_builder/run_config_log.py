"""What a crew run writes to crew.log about its configuration.

Two records, both written by the crew subprocess:

- :func:`log_run_received`, as soon as the child's logging is up: which crew,
  which process and model, how many agents and tasks, the run's inputs.
- :func:`log_crew_plan`, just before the crew is built: each agent and task, so
  a run that fails to build still shows what it was asked to build.

Both only read. The config arrives as JSON from a request, so every read is
type-checked and a malformed entry logs as a placeholder instead of raising.
Whether a config is valid is ``CrewPreparation``'s decision; a log line must
never be what fails a run.

Never logged: the config's values (it carries decrypted tool configs, so only
its keys are logged) and credential strings in the inputs (masked first).

Kept free of engine imports: the crew subprocess imports this.
"""

import json
import logging
from typing import List, Mapping, Optional

from src.services.agent_builder.task_wiring import crew_process
from src.utils.sensitive_data_utils import mask_sensitive_strings

Entry = Mapping[str, object]

_TAG = "[JOB_CONFIGURATION]"
_PREVIEW = 100


def _section(config: Entry, key: str) -> Entry:
    value = config.get(key)
    return value if isinstance(value, Mapping) else {}


def _entries(config: Entry, key: str) -> List[Entry]:
    """The mapping entries of ``config[key]``; anything else is skipped."""
    value = config.get(key)
    if not isinstance(value, list):
        return []
    return [item for item in value if isinstance(item, Mapping)]


def _text(entry: Entry, key: str, default: str, limit: Optional[int] = None) -> str:
    value = entry.get(key)
    if not isinstance(value, str) or not value:
        return default
    return value[:limit] if limit else value


def _first_text(*values: object) -> Optional[str]:
    for value in values:
        if isinstance(value, str) and value.strip():
            return value
    return None


def crew_name(config: Entry) -> str:
    """The crew's name: its crew section's, else the run's, else "Unnamed"."""
    name = _first_text(_section(config, "crew").get("name"), config.get("run_name"))
    return name or "Unnamed"


def crew_model(config: Entry) -> str:
    """The run's model, else the crew section's, else "default"."""
    model = _first_text(config.get("model"), _section(config, "crew").get("model"))
    return model or "default"


def _group_id(group_context: object) -> str:
    value = getattr(group_context, "primary_group_id", None)
    return str(value) if value else "N/A"


def inputs_line(inputs: object) -> Optional[str]:
    """How a run's inputs are logged, or None when it has none."""
    if not inputs:
        return None
    if isinstance(inputs, str):
        return f"Inputs (string): {inputs}"
    return "Inputs: " + json.dumps(mask_sensitive_strings(inputs), default=str)


def llm_label(llm: object) -> str:
    """An agent's LLM setting as one short label."""
    if isinstance(llm, str):
        return llm
    if isinstance(llm, Mapping):
        model = llm.get("model") or "default"
        return f"{model} (temp: {llm.get('temperature', 'default')})"
    return type(llm).__name__


def log_run_received(
    logger: logging.Logger,
    execution_id: str,
    crew_config: object,
    inputs: object,
    group_context: object,
) -> None:
    """Log what a crew run was asked to do, as soon as its logging is up."""
    logger.info("%s ========== EXECUTION %s ==========", _TAG, execution_id)
    if isinstance(crew_config, Mapping):
        name = crew_name(crew_config)
        process = crew_process(crew_config) or "sequential"
        model = crew_model(crew_config)
        agents = len(_entries(crew_config, "agents"))
        tasks = len(_entries(crew_config, "tasks"))
        logger.info("%s Crew: %s", _TAG, name)
        logger.info("%s Process: %s, model: %s", _TAG, process, model)
        logger.info("%s Agents: %d, tasks: %d", _TAG, agents, tasks)
        # Keys only: the config carries decrypted tool configs.
        keys = sorted(str(key) for key in crew_config)
        logger.info("%s Config keys: %s", _TAG, keys)
    else:
        kind = type(crew_config).__name__
        logger.error("%s crew_config is not a dict: %s", _TAG, kind)
    logger.info("%s Group ID: %s", _TAG, _group_id(group_context))
    line = inputs_line(inputs)
    if line:
        logger.info("%s %s", _TAG, line)
    for handler in logger.handlers:
        handler.flush()


def _log_agent(logger: logging.Logger, number: int, agent: Entry) -> None:
    role = _text(agent, "role", "Unknown Role")
    agent_id = agent.get("id") or "no id"
    logger.info("%s   Agent %d (%s): %s", _TAG, number, agent_id, role)
    goal = _text(agent, "goal", "No goal specified")
    logger.info("%s     Goal: %s", _TAG, goal)
    sources = agent.get("knowledge_sources")
    if isinstance(sources, list) and sources:
        logger.info("%s     Knowledge Sources: %d", _TAG, len(sources))
        for index, source in enumerate(sources, 1):
            shown = mask_sensitive_strings(source)
            logger.info("%s       Source %d: %s", _TAG, index, shown)
    else:
        logger.info("%s     Knowledge Sources: None", _TAG)
    llm = agent.get("llm")
    if llm:
        logger.info("%s     LLM: %s", _TAG, llm_label(llm))


def _log_task(logger: logging.Logger, number: int, task: Entry) -> None:
    description = _text(task, "description", "No description", _PREVIEW)
    logger.info("%s   Task %d: %s", _TAG, number, description)
    logger.info("%s     Agent: %s", _TAG, task.get("agent") or "Unknown")
    expected = _text(task, "expected_output", "Not specified", _PREVIEW)
    logger.info("%s     Expected Output: %s", _TAG, expected)


def log_crew_plan(
    logger: logging.Logger, execution_id: str, crew_config: object
) -> None:
    """Log each agent and task of a crew, before the crew is built."""
    logger.info("%s ========== CONFIGURATION FOR %s ==========", _TAG, execution_id)
    if not isinstance(crew_config, Mapping):
        kind = type(crew_config).__name__
        logger.error("%s crew_config is not a dict: %s", _TAG, kind)
        return
    agents = _entries(crew_config, "agents")
    logger.info("%s Number of Agents: %d", _TAG, len(agents))
    for number, agent in enumerate(agents, 1):
        _log_agent(logger, number, agent)
    tasks = _entries(crew_config, "tasks")
    logger.info("%s Number of Tasks: %d", _TAG, len(tasks))
    for number, task in enumerate(tasks, 1):
        _log_task(logger, number, task)
