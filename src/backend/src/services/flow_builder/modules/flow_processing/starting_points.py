"""Starting points: the crews a flow runs first, one per crew id.

Starting points that share a crew id become one crew whose tasks run in order.
A crew with more than one async task gets a sync completion task to join on,
because a crew cannot end on several async tasks.
"""

from collections.abc import Mapping
from typing import Optional

from src.core.logger import LoggerManager
from src.services.execution.harnesses import active_harness
from src.services.flow_builder.modules.flow_class_state import config_records
from src.services.flow_builder.modules.flow_processing.canvas import text_id
from src.services.flow_builder.modules.flow_processing.task_build import (
    STARTING_POINT,
    CrewRef,
    FlowBuild,
    RuntimeTask,
    build_crew_tasks,
    flow_build,
    load_crew,
)
from src.utils.user_context import GroupContext

logger = LoggerManager.get_instance().flow

#: (method name, task ids, task objects, crew name, crew row).
StartingPointCrew = tuple[str, list[str], list[object], str, object]

_PREVIEW = 50


async def process_starting_points(
    flow_config: dict[str, object],
    all_tasks: dict[str, object],
    repositories: Optional[dict[str, object]],
    group_context: Optional[GroupContext],
    callbacks: Optional[Mapping[str, object]],
) -> list[StartingPointCrew]:
    """Build each starting-point crew's tasks into ``all_tasks``; one entry per crew."""
    logger.info("Processing starting points")
    build = flow_build(flow_config, repositories, group_context, callbacks)
    if build is None:
        logger.warning("No task repository provided for starting points")
        return []
    methods: list[StartingPointCrew] = []
    for crew_idx, (crew_id, task_ids) in enumerate(_group_by_crew(flow_config).items()):
        logger.info(
            "Processing crew %s with %d tasks: %s", crew_id, len(task_ids), task_ids
        )
        try:
            entry = await _starting_point(build, crew_idx, crew_id, task_ids, all_tasks)
        except Exception as exc:
            # One crew that cannot be built must not stop the others.
            logger.error("Error processing crew %s: %s", crew_id, exc, exc_info=True)
            continue
        if entry is not None:
            methods.append(entry)
    logger.info("Processed %d starting points", len(methods))
    return methods


def _group_by_crew(flow_config: Mapping[str, object]) -> dict[str, list[str]]:
    """The starting points' task ids, grouped by the crew that runs them."""
    crews: dict[str, list[str]] = {}
    for idx, start_point in enumerate(config_records(flow_config, "startingPoints")):
        task_id = text_id(start_point.get("taskId"))
        crew_id = text_id(start_point.get("crewId"))
        logger.info("Starting point %d: task_id=%s, crew_id=%s", idx, task_id, crew_id)
        if not task_id or not crew_id:
            logger.warning("Starting point %d missing task_id or crew_id", idx)
            continue
        crews.setdefault(crew_id, []).append(task_id)
    logger.info("Grouped starting points into %d crews", len(crews))
    return crews


async def _starting_point(
    build: FlowBuild,
    crew_idx: int,
    crew_id: str,
    task_ids: list[str],
    all_tasks: dict[str, object],
) -> Optional[StartingPointCrew]:
    """One starting-point crew, or ``None`` when its crew or every task is missing."""
    crew_data = await load_crew(build, crew_id)
    if not crew_data:
        logger.warning("Crew %s not found", crew_id)
        return None
    crew = CrewRef(crew_id, crew_data)
    tasks = await build_crew_tasks(build, STARTING_POINT, crew, task_ids, all_tasks)
    if not tasks:
        return None
    parallel = _join_parallel_tasks(crew_id, tasks, task_ids)
    method_name = f"starting_point_{crew_idx}"
    logger.info(
        "Added starting point %s for crew %s with %d tasks (including %d parallel)",
        method_name,
        crew_id,
        len(tasks),
        parallel,
    )
    name = getattr(crew_data, "name", None)
    crew_name = name if isinstance(name, str) else f"Crew {crew_idx}"
    task_objects: list[object] = list(tasks)
    # Ids match listeners to this crew; objects build it; the row configures it.
    return (method_name, task_ids, task_objects, crew_name, crew_data)


def _join_parallel_tasks(
    crew_id: str, tasks: list[RuntimeTask], task_ids: list[str]
) -> int:
    """Append a sync task joining two or more async ones; return the async count.

    Both runtimes need a sync task to join on, so the completion task waits on
    ALL async tasks and runs on the last one's agent.
    """
    async_tasks = [task for task in tasks if getattr(task, "async_execution", False)]
    if len(async_tasks) <= 1:
        return len(async_tasks)
    completion: RuntimeTask = active_harness().build_task(
        description="Aggregate and return results from parallel task executions",
        expected_output="Combined results from all parallel tasks",
        agent=async_tasks[-1].agent,
        context=async_tasks,
        async_execution=False,
    )
    tasks.append(completion)
    task_ids.append(f"auto_completion_{crew_id[:8]}")
    logger.info(
        "Auto-created completion task for crew %s to enable parallel execution",
        crew_id,
    )
    logger.info(
        "  %d tasks will run in PARALLEL, completion task aggregates results",
        len(async_tasks),
    )
    logger.info("  Parallel tasks: %s", [_preview(task) for task in async_tasks])
    return len(async_tasks)


def _preview(task: RuntimeTask) -> str:
    text = task.description
    return text[:_PREVIEW] + "..." if len(text) > _PREVIEW else text
