"""Routers: after a crew finishes, pick a route and run that route's tasks.

A router's ``routes`` maps each route name to its task configs (all from one
crew) and ``routeConditions`` maps it to the condition that selects it. Building
a route's tasks is what registers them in ``all_tasks``.
"""

from collections.abc import Mapping
from typing import Optional

from src.core.logger import LoggerManager
from src.services.flow_builder.modules.flow_class_state import config_records, record
from src.services.flow_builder.modules.flow_processing.canvas import Node, text_id
from src.services.flow_builder.modules.flow_processing.task_build import (
    ROUTER,
    CrewRef,
    FlowBuild,
    RuntimeTask,
    build_flow_task,
    flow_build,
    load_crew,
)
from src.utils.user_context import GroupContext

logger = LoggerManager.get_instance().flow

#: {"name", "condition", "tasks", "crew_id"} for one route.
Route = dict[str, object]
#: (router method name, its routes).
RouterEntry = tuple[str, list[Route]]


async def process_routers(
    flow_config: dict[str, object],
    all_tasks: dict[str, object],
    repositories: Optional[dict[str, object]],
    group_context: Optional[GroupContext],
    callbacks: Optional[Mapping[str, object]],
) -> list[RouterEntry]:
    """Build every route's tasks into ``all_tasks``; one entry per router."""
    logger.info("Processing routers")
    build = flow_build(flow_config, repositories, group_context, callbacks)
    if build is None:
        logger.warning("No task repository provided for routers")
        return []
    routers: list[RouterEntry] = []
    for idx, router_config in enumerate(config_records(flow_config, "routers")):
        entry = await _router(build, idx, router_config, all_tasks)
        if entry is not None:
            routers.append(entry)
    logger.info("Processed %d routers", len(routers))
    return routers


async def _router(
    build: FlowBuild, idx: int, router_config: Node, all_tasks: dict[str, object]
) -> Optional[RouterEntry]:
    """One router with its buildable routes, or ``None`` when it has none."""
    listen_to_crew_id = router_config.get("listenToCrewId")
    if not listen_to_crew_id:
        # Skipping here also skips the task registration below, so this guard
        # decides whether a route's tasks reach `all_tasks` at all.
        logger.warning("Router %d missing listenToCrewId", idx)
        return None
    routes = record(router_config.get("routes"))
    conditions = record(router_config.get("routeConditions"))
    # Route names only: each route's task configs can carry tool settings.
    logger.info("Router %d routes: %s", idx, list(routes))
    logger.info("Router %d route_conditions: %s", idx, conditions)
    processed: list[Route] = []
    try:
        for route_name, task_configs in routes.items():
            built = await _route(build, idx, route_name, task_configs, all_tasks)
            if built is not None:
                crew_id, tasks = built
                processed.append(
                    {
                        "name": route_name,
                        "condition": conditions.get(route_name, ""),
                        "tasks": tasks,
                        "crew_id": crew_id,
                    }
                )
    except Exception as exc:
        # One router that cannot be built must not stop the others.
        logger.error("Error processing router %d: %s", idx, exc, exc_info=True)
        return None
    if not processed:
        logger.warning("No valid routes found for router %d", idx)
        return None
    method_name = f"router_{idx}"
    logger.info(
        "Added router %s with %d routes, listening to '%s'",
        method_name,
        len(processed),
        listen_to_crew_id,
    )
    return (method_name, processed)


async def _route(
    build: FlowBuild,
    idx: int,
    route_name: str,
    task_configs: object,
    all_tasks: dict[str, object],
) -> Optional[tuple[str, list[RuntimeTask]]]:
    """A route's crew id and tasks, or ``None`` when its crew or every task is missing."""
    configs = _task_configs(task_configs)
    logger.info("  Route '%s' has %d task config(s)", route_name, len(configs))
    if not configs:
        logger.warning("Route '%s' has no task configs", route_name)
        return None
    # All of a route's tasks come from the same crew.
    crew_id = text_id(configs[0].get("crewId"))
    if not crew_id:
        logger.warning("Route '%s' missing crew_id in router %d", route_name, idx)
        return None
    crew_data = await load_crew(build, crew_id)
    if not crew_data:
        logger.warning("Crew %s not found for route %s", crew_id, route_name)
        return None
    crew = CrewRef(crew_id, crew_data)
    tasks: list[RuntimeTask] = []
    for config in configs:
        task_id = text_id(config.get("id"))
        if not task_id:
            continue
        built = await build_flow_task(
            build, ROUTER, crew, task_id, f" for route {route_name}"
        )
        if built is not None:
            all_tasks[task_id] = built.task
            tasks.append(built.task)
    if not tasks:
        logger.warning("No valid tasks found for route %s", route_name)
        return None
    logger.info("Added route '%s' with %d tasks", route_name, len(tasks))
    return crew_id, tasks


def _task_configs(value: object) -> list[Node]:
    """A route's task configs (dict entries of a list); anything else has none."""
    if not isinstance(value, list):
        return []
    return [entry for entry in value if isinstance(entry, dict)]
