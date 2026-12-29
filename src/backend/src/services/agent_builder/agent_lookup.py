"""Resolve the agent a task names to one of the crew's built agents.

A task may name its agent by the key the agent was stored under, by a prefixed
canvas id (``agent_agent-<uuid>``), or by the agent config's ``id`` while the
agent was stored under its name. ``CrewPreparation._find_agent_by_reference``
delegates here.
"""

from __future__ import annotations

from typing import Mapping, Optional

from src.core.logger import LoggerManager

logger = LoggerManager.get_instance().crew

_CANVAS_PREFIX = "agent_agent-"


def _by_canvas_uuid(agents: Mapping[str, object], reference: str) -> Optional[object]:
    """The agent whose key contains the UUID of an ``agent_agent-<uuid>`` id."""
    if not reference.startswith(_CANVAS_PREFIX):
        return None
    uuid_part = reference[len(_CANVAS_PREFIX) :]
    for agent_key, stored_agent in agents.items():
        if uuid_part in agent_key:
            logger.info("Found agent by UUID match: %s -> %s", reference, agent_key)
            return stored_agent
    return None


def _by_config_id(
    agents: Mapping[str, object], agent_configs: object, reference: str
) -> Optional[object]:
    """The agent stored under the name of the config whose ``id`` is ``reference``."""
    if not isinstance(agent_configs, list):
        return None
    for agent_config in agent_configs:
        if not isinstance(agent_config, dict):
            continue
        if agent_config.get("id", "") != reference:
            continue
        agent_name = agent_config.get(
            "name", agent_config.get("id", agent_config.get("role", ""))
        )
        stored_agent = agents.get(str(agent_name))
        if stored_agent:
            logger.info(
                "Found agent by config ID match: %s -> %s", reference, agent_name
            )
            return stored_agent
    return None


def find_agent_by_reference(
    agents: Mapping[str, object], agent_configs: object, reference: str
) -> Optional[object]:
    """The built agent ``reference`` names, or None.

    Args:
        agents: the crew's built agents, keyed as ``_create_agents`` stored them.
        agent_configs: the crew config's ``agents`` section.
        reference: the task's agent reference (name, id, role, or prefixed id).
    """
    logger.info("[_find_agent_by_reference] Looking for agent: '%s'", reference)
    logger.info("[_find_agent_by_reference] Available agents: %s", sorted(agents))
    if not reference or reference == "unknown":
        logger.info(
            "[_find_agent_by_reference] Returning None for unknown/empty reference"
        )
        return None
    agent = agents.get(reference)
    if agent:
        logger.info("[_find_agent_by_reference] Found by direct lookup: %s", reference)
        return agent
    found = _by_canvas_uuid(agents, reference) or _by_config_id(
        agents, agent_configs, reference
    )
    if found is None:
        logger.warning("Could not find agent for reference: %s", reference)
    return found
