"""Listeners: crews that run when the tasks they listen to finish.

Listener entries that share a crew id are merged into one crew, so a crew listens
once (crew-level, not task-level) and runs all its tasks in order. ROUTER
listeners are left to the routers.
"""

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Optional

from src.core.logger import LoggerManager
from src.services.flow_builder.modules.flow_class_state import config_records
from src.services.flow_builder.modules.flow_processing.canvas import text_id
from src.services.flow_builder.modules.flow_processing.task_build import (
    LISTENER,
    CrewRef,
    FlowBuild,
    build_crew_tasks,
    flow_build,
    load_crew,
)
from src.utils.user_context import GroupContext

logger = LoggerManager.get_instance().flow

#: (method name, crew id, task ids, task objects, crew name, the task ids it
#: listens to, condition type, crew row).
ListenerCrewEntry = tuple[
    str, str, list[str], list[object], str, list[str], str, object
]


@dataclass
class _ListenerGroup:
    """Every listener entry for one crew, merged."""

    condition_type: str
    task_ids: list[str] = field(default_factory=list)
    #: Ordered and de-duplicated (a dict keeps insertion order).
    listen_to: dict[str, None] = field(default_factory=dict)


async def process_listeners(
    flow_config: dict[str, object],
    all_tasks: dict[str, object],
    repositories: Optional[dict[str, object]],
    group_context: Optional[GroupContext],
    callbacks: Optional[Mapping[str, object]],
) -> list[ListenerCrewEntry]:
    """Build each listener crew's tasks into ``all_tasks``; one entry per crew."""
    logger.info("Processing listeners with crew grouping")
    build = flow_build(flow_config, repositories, group_context, callbacks)
    if build is None:
        logger.warning("No task repository provided for listeners")
        return []
    methods: list[ListenerCrewEntry] = []
    for crew_idx, (crew_id, group) in enumerate(_group_by_crew(flow_config).items()):
        entry = await _listener_crew(build, crew_idx, crew_id, group, all_tasks)
        if entry is not None:
            methods.append(entry)
    logger.info("Processed %d listener crews", len(methods))
    return methods


def _group_by_crew(flow_config: Mapping[str, object]) -> dict[str, _ListenerGroup]:
    """The listener entries merged per crew id, ROUTER listeners left out."""
    crews: dict[str, _ListenerGroup] = {}
    for idx, listener in enumerate(config_records(flow_config, "listeners")):
        crew_id = text_id(listener.get("crewId"))
        raw_targets = listener.get("listenToTaskIds")
        targets = raw_targets if isinstance(raw_targets, list) else []
        raw_condition = listener.get("conditionType")
        condition_type = raw_condition if isinstance(raw_condition, str) else "NONE"
        logger.info(
            "Listener %d: crew_id=%s, listenToTaskIds=%s, conditionType=%s",
            idx,
            crew_id,
            targets,
            condition_type,
        )
        if not crew_id:
            logger.warning("Listener %d missing crew_id, skipping", idx)
            continue
        if condition_type == "ROUTER":
            logger.info(
                "Listener %d is ROUTER type, skipping (handled by routers)", idx
            )
            continue
        group = crews.setdefault(crew_id, _ListenerGroup(condition_type))
        _merge(group, listener, targets, condition_type)
    logger.info("Grouped listeners into %d crews", len(crews))
    return crews


def _merge(
    group: _ListenerGroup,
    listener: Mapping[str, object],
    targets: list[object],
    condition_type: str,
) -> None:
    """Add one listener entry's tasks and targets to its crew's group."""
    for task_config in config_records(listener, "tasks"):
        task_id = text_id(task_config.get("id"))
        if task_id and task_id not in group.task_ids:
            group.task_ids.append(task_id)
    for target in targets:
        target_id = text_id(target)
        if target_id:
            group.listen_to[target_id] = None
    # A crew listening to several tasks waits for all of them.
    if len(group.listen_to) > 1 and condition_type == "NONE":
        group.condition_type = "AND"


async def _listener_crew(
    build: FlowBuild,
    crew_idx: int,
    crew_id: str,
    group: _ListenerGroup,
    all_tasks: dict[str, object],
) -> Optional[ListenerCrewEntry]:
    """One listener crew, or ``None`` when it has no buildable task."""
    listen_to = list(group.listen_to)
    logger.info(
        "Processing listener crew %s with %d tasks", crew_id, len(group.task_ids)
    )
    logger.info("  Tasks to execute: %s", group.task_ids)
    logger.info("  Listening to: %s", listen_to)
    logger.info("  Condition type: %s", group.condition_type)
    if not group.task_ids:
        logger.warning("No tasks for listener crew %s, skipping", crew_id)
        return None
    try:
        crew_data = await load_crew(build, crew_id)
        if not crew_data:
            logger.warning("Crew %s not found for listener", crew_id)
            return None
        crew = CrewRef(crew_id, crew_data)
        tasks = await build_crew_tasks(build, LISTENER, crew, group.task_ids, all_tasks)
    except Exception as exc:
        # One crew that cannot be built must not stop the others.
        logger.error(
            "Error processing listener crew %s: %s", crew_id, exc, exc_info=True
        )
        return None
    if not tasks:
        logger.warning("No valid tasks found for listener crew %s", crew_id)
        return None
    method_name = f"listener_{crew_idx}"
    logger.info(
        "Added listener crew %s for crew %s with %d sequential tasks",
        method_name,
        crew_id,
        len(tasks),
    )
    name = getattr(crew_data, "name", None)
    crew_name = name if isinstance(name, str) else f"Listener Crew {crew_idx}"
    task_objects: list[object] = list(tasks)
    return (
        method_name,
        crew_id,
        group.task_ids,
        task_objects,
        crew_name,
        listen_to,
        group.condition_type,
        crew_data,
    )
