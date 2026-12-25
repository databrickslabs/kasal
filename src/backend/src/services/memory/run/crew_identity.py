"""The crew id a run's memory is stored and found under.

It is deterministic: the same crew STRUCTURE (agent roles, task names, crew
name, model, teamspace) gives the same id on every run, so memory persists
across runs. The run name is deliberately not part of it — it is generated per
run, and including it once stored each run's memory where no later run looked.

Every id starts with the teamspace's group id. The id is provenance, never a
read scope (recall scopes by ``group_id``), but the prefix keeps two teamspaces
with identical crews from sharing a store directory.
"""

from __future__ import annotations

import hashlib
import json
from typing import Dict, List, Mapping

from src.core.logger import LoggerManager

logger = LoggerManager.get_instance().crew


def _dicts(value: object) -> List[Dict[str, object]]:
    """The objects of a list (or tuple) of agents or tasks; other items do not count."""
    if not isinstance(value, (list, tuple)):
        return []
    return [item for item in value if isinstance(item, dict)]


def _crew_name(config: Mapping[str, object]) -> object:
    """The crew's name: its own, else its ``crew`` block's, else ``unnamed_crew``."""
    crew = config.get("crew")
    fallback = (
        crew.get("name", "unnamed_crew") if isinstance(crew, dict) else "unnamed_crew"
    )
    return config.get("name", fallback)


def crew_identifier(
    config: Mapping[str, object], group_id: object
) -> Dict[str, object]:
    """What the hashed id is made of; lists are sorted so order does not matter."""
    return {
        # Values stay as written (they are hashed); ``key=str`` orders strings
        # exactly as before and lets a stray None sort instead of raising.
        "agent_roles": sorted(
            (a.get("role", "") for a in _dicts(config.get("agents"))), key=str
        ),
        "task_names": sorted(
            (
                t.get("name", str(t.get("description", ""))[:50])
                for t in _dicts(config.get("tasks"))
            ),
            key=str,
        ),
        "crew_name": _crew_name(config),
        "model": config.get("model", "default"),
        "group_id": group_id,
    }


def crew_id_for(config: Mapping[str, object]) -> str:
    """The crew id for a run's configuration, always prefixed with its group id.

    A given ``crew_id`` is used (prefixed if it is not already), then a
    ``database_crew_id``, and otherwise a hash of ``crew_identifier``.
    """
    group_id = config.get("group_id") or "default"

    given = config.get("crew_id")
    if given:
        provided = str(given)
        if provided.startswith(f"{group_id}_"):
            return provided
        crew_id = f"{group_id}_{provided}"
        logger.info("Prefixed the provided crew_id with its group: %s", crew_id)
        return crew_id

    db_crew_id = config.get("database_crew_id")
    if db_crew_id:
        crew_id = f"{group_id}_crew_db_{db_crew_id}"
        logger.info("Using database crew_id with group isolation: %s", crew_id)
        return crew_id

    payload = json.dumps(crew_identifier(config, group_id), sort_keys=True)
    digest = hashlib.md5(payload.encode(), usedforsecurity=False).hexdigest()
    crew_id = f"{group_id}_crew_{digest[:8]}"
    logger.debug("crew_id %s is md5 %s of the crew structure", crew_id, digest)
    logger.info(
        "Generated crew_id %s; the same crew structure in group %s gets it on every run",
        crew_id,
        group_id,
    )
    return crew_id
