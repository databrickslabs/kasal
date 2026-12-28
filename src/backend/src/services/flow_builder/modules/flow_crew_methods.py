"""The flow class's crew methods: one per starting-point crew, one per listener crew.

ONE method per crew, not per task: a crew's tasks run in sequence inside its
method, ordered by ``task.context`` (set by ``FlowProcessorManager``). A crew the
resume skips becomes a stub that hands on its checkpointed output instead.

Both loops were inline in ``FlowBuilder._create_dynamic_flow``.
``tests/unit/services/flow_builder/test_crew_skip_gate_wiring.py`` checks the
skip calls here structurally: each must hash the tasks its own loop binds.
"""

from collections.abc import Mapping, Sequence
from typing import Optional

from src.core.logger import LoggerManager
from src.services.flow_builder.modules.flow_assembly import (
    FlowAssembly,
    ListenerCrew,
    StartingPoint,
    default_start_method,
)
from src.services.flow_builder.modules.flow_class_state import config_records
from src.services.flow_builder.modules.flow_gate_methods import add_connection_gate
from src.services.flow_builder.modules.flow_router_methods import (
    RouterConfig,
    route_task_methods,
)
from src.services.flow_builder.runtime import and_, or_

logger = LoggerManager.get_instance().flow

_BANNER = "=" * 100


def _banner(message: str, count: int) -> None:
    logger.info(_BANNER)
    logger.info(message, count)
    logger.info(_BANNER)


def _join_kind(condition_type: str) -> str:
    """The condition type a listener method is built with: AND, OR or NONE."""
    return condition_type if condition_type in ("AND", "OR") else "NONE"


def _starting_point_crew_name(
    frontend: list[dict[str, object]], task_ids: Sequence[object], db_crew_name: str
) -> str:
    """The crew's name from the flow config; the database name otherwise.

    The flow config holds the name the user gave the crew; the database row can
    carry an agent role instead. Matched by task id.
    """
    own_task_ids = {str(task_id) for task_id in task_ids}
    for config in frontend:
        task_id = config.get("taskId")
        if task_id and str(task_id) in own_task_ids:
            name = config.get("crewName")
            if name:
                logger.info(
                    "  Using crew name from flow config: '%s' (database had: '%s')",
                    name,
                    db_crew_name,
                )
                return str(name)
            break
    return db_crew_name


def _listener_crew_name(
    listeners: list[dict[str, object]], crew_id: str, db_crew_name: str
) -> str:
    """The listener crew's name from the flow config, matched by crew id."""
    for config in listeners:
        if config.get("crewId") == crew_id:
            name = config.get("name") or config.get("crewName")
            if name:
                logger.info(
                    "  Using crew name from flow config: '%s' (database had: '%s')",
                    name,
                    db_crew_name,
                )
                return str(name)
            break
    return db_crew_name


def add_starting_point_methods(
    assembly: FlowAssembly, starting_points: Sequence[StartingPoint]
) -> None:
    """Add the method for each starting-point crew."""
    _banner(
        "ADDING START METHODS - Processing %d starting point crews",
        len(starting_points),
    )
    frontend = config_records(assembly.flow_config, "startingPoints")
    for method_name, task_ids, crew_tasks, db_crew_name, crew_data in starting_points:
        sequence = assembly.crew_sequences[method_name]
        crew_name = _starting_point_crew_name(frontend, task_ids, db_crew_name)
        logger.info(
            "Creating start method for crew: %s (sequence: %s)", crew_name, sequence
        )
        logger.info("  Method name: %s", method_name)
        logger.info("  Task IDs: %s", task_ids)
        logger.info("  Number of tasks: %d", len(crew_tasks))

        # May this crew's stored output stand in for running it? Both the
        # resume point and what has changed since decide that; see
        # flow_builder/checkpoint_skip.py.
        if assembly.skip_policy.may_skip(crew_name, crew_tasks, sequence):
            logger.info(
                "  ⏭️  SKIPPING crew '%s' (sequence %s < resume_from %s)",
                crew_name,
                sequence,
                assembly.resume_from_crew_sequence,
            )
            assembly.members[method_name] = assembly.factory.create_skipped_crew_method(
                method_name=method_name,
                crew_name=crew_name,
                crew_sequence=sequence,
                is_starting_point=True,
                checkpoint_output=assembly.checkpoint_output(crew_name),
            )
            logger.info(
                "  ✅ Created SKIP method '%s' for crew '%s' (checkpoint resume)",
                method_name,
                crew_name,
            )
        elif crew_tasks:
            assembly.record_crew(method_name, crew_name, crew_tasks)
            assembly.members[method_name] = (
                assembly.factory.create_starting_point_crew_method(
                    method_name=method_name,
                    task_list=crew_tasks,
                    crew_name=crew_name,
                    callbacks=assembly.callbacks,
                    group_context=assembly.group_context,
                    create_execution_callbacks=assembly.create_execution_callbacks,
                    crew_data=crew_data,
                    user_token=assembly.user_token,
                    group_id=assembly.group_id,
                )
            )
            logger.info(
                "  ✅ Created start method '%s' for crew '%s' with %d sequential tasks",
                method_name,
                crew_name,
                len(crew_tasks),
            )
        else:
            logger.error(
                "  ❌ No tasks found for crew '%s', skipping start method creation",
                crew_name,
            )


def _first_wanted(task_ids: Sequence[object], wanted: set[str]) -> Optional[str]:
    """The first of a crew's task ids that the listener waits for, or None."""
    return next((str(task_id) for task_id in task_ids if str(task_id) in wanted), None)


def _starting_point_sources(
    wanted: set[str], starting_points: Sequence[StartingPoint]
) -> list[str]:
    sources: list[str] = []
    for sp_method, sp_task_ids, *_sp_rest in starting_points:
        task_id = _first_wanted(sp_task_ids, wanted)
        if task_id is not None and sp_method not in sources:
            sources.append(sp_method)
            logger.info(
                "  Found starting point %s matches listen target %s",
                sp_method,
                task_id,
            )
    return sources


def _listener_sources(
    method_name: str, wanted: set[str], listener_crews: Sequence[ListenerCrew]
) -> list[str]:
    sources: list[str] = []
    for other in listener_crews:
        other_method = other[0]
        if other_method == method_name:
            continue
        task_id = _first_wanted(other[2], wanted)
        if task_id is not None and other_method not in sources:
            sources.append(other_method)
            logger.info(
                "  Found listener %s (crew '%s') matches listen target %s",
                other_method,
                other[4],
                task_id,
            )
    return sources


def _listen_sources(
    method_name: str,
    listen_to_task_ids: Sequence[object],
    starting_points: Sequence[StartingPoint],
    listener_crews: Sequence[ListenerCrew],
    route_methods: Mapping[str, str],
) -> list[str]:
    """The methods a listener crew waits for.

    Starting points first. Then the other listener crews, when no starting
    point matched, which is what lets one listener follow another. Then router
    route targets, so a listener chained AFTER a router branch triggers when
    that branch's crew finishes rather than when the router's source does.
    That last step is additive (a route task id is owned only by its route
    listener), and for an OR listener spanning several branches it collects
    every branch method, so ``or_`` fires after whichever ran.
    """
    wanted = {str(task_id) for task_id in listen_to_task_ids}
    sources = _starting_point_sources(wanted, starting_points)
    if not sources:
        sources = _listener_sources(method_name, wanted, listener_crews)

    for listen_id in listen_to_task_ids:
        route_method = route_methods.get(str(listen_id))
        if route_method and route_method not in sources:
            sources.append(route_method)
            logger.info(
                "  Found router route method %s matches listen target %s",
                route_method,
                listen_id,
            )

    logger.info("  Matched %d methods: %s", len(sources), sources)
    return sources


def _method_condition(
    gate_method: object, condition_type: str, sources: list[str], default_start: str
) -> object:
    """What the listener listens to: its gate, an AND/OR join, or one method."""
    if gate_method:
        # The connection has an approval: the listener follows the gate, not
        # the source crew.
        logger.info("  Using HITL gate condition: %s", gate_method)
        return gate_method
    if condition_type == "AND" and len(sources) > 1:
        logger.info("  Using AND condition for %d methods", len(sources))
        return and_(*sources)
    if condition_type == "OR" and len(sources) > 1:
        logger.info("  Using OR condition for %d methods", len(sources))
        return or_(*sources)
    # One method, or condition type NONE.
    condition = sources[0] if sources else default_start
    logger.info("  Using simple condition: %s", condition)
    return condition


def add_listener_methods(
    assembly: FlowAssembly,
    listener_crews: Sequence[ListenerCrew],
    starting_points: Sequence[StartingPoint],
    routers: Sequence[RouterConfig],
) -> None:
    """Add the method for each listener CREW (not per task), and its gate."""
    _banner(
        "ADDING LISTENER METHODS - Processing %d listener crews (crew-level "
        "orchestration)",
        len(listener_crews),
    )
    listeners = config_records(assembly.flow_config, "listeners")
    route_methods = route_task_methods(routers)
    default_start = default_start_method(starting_points)

    for (
        method_name,
        crew_id,
        task_ids,
        listener_tasks,
        db_crew_name,
        listen_to_task_ids,
        condition_type,
        crew_data,
    ) in listener_crews:
        sequence = assembly.crew_sequences[method_name]
        crew_name = _listener_crew_name(listeners, crew_id, db_crew_name)
        logger.info(
            "Creating listener for crew: %s (crew_id: %s, sequence: %s)",
            crew_name,
            crew_id,
            sequence,
        )
        logger.info("  Method name: %s", method_name)
        logger.info("  Task IDs: %s", task_ids)
        logger.info("  Number of tasks: %d", len(listener_tasks))
        logger.info("  Listening to task IDs: %s", listen_to_task_ids)
        logger.info("  Condition type: %s", condition_type)

        if not listener_tasks:
            logger.warning("  ⏭️  Skipping listener crew %s - no tasks", crew_name)
            continue
        if not listen_to_task_ids:
            logger.warning(
                "  ⏭️  Skipping listener crew %s - no listen targets", crew_name
            )
            continue

        sources = _listen_sources(
            method_name,
            listen_to_task_ids,
            starting_points,
            listener_crews,
            route_methods,
        )
        gate_method = add_connection_gate(
            assembly,
            crew_id=crew_id,
            task_ids=task_ids,
            crew_name=crew_name,
            source_method=sources[0] if sources else default_start,
            target_sequence=sequence,
        )
        condition = _method_condition(
            gate_method, condition_type, sources, default_start
        )

        # Same decision as the starting points, asked in build order so a crew
        # after an edited one inherits the re-run.
        if assembly.skip_policy.may_skip(crew_name, listener_tasks, sequence):
            logger.info(
                "  ⏭️  SKIPPING listener crew '%s' (sequence %s < resume_from %s)",
                crew_name,
                sequence,
                assembly.resume_from_crew_sequence,
            )
            assembly.members[method_name] = assembly.factory.create_skipped_crew_method(
                method_name=method_name,
                crew_name=crew_name,
                crew_sequence=sequence,
                is_starting_point=False,
                method_condition=condition,
                condition_type=_join_kind(condition_type),
                checkpoint_output=assembly.checkpoint_output(crew_name),
            )
            logger.info(
                "  ✅ Created SKIP listener '%s' for crew '%s' (checkpoint resume)",
                method_name,
                crew_name,
            )
        else:
            assembly.record_crew(method_name, crew_name, listener_tasks)
            assembly.members[method_name] = assembly.factory.create_listener_method(
                method_name=method_name,
                listener_tasks=listener_tasks,
                method_condition=condition,
                condition_type=_join_kind(condition_type),
                callbacks=assembly.callbacks,
                group_context=assembly.group_context,
                create_execution_callbacks=assembly.create_execution_callbacks,
                crew_name=crew_name,
                crew_data=crew_data,
                user_token=assembly.user_token,
                group_id=assembly.group_id,
            )
            logger.info(
                "  ✅ Created listener '%s' for crew '%s' with %d sequential tasks, "
                "listening to: %s",
                method_name,
                crew_name,
                len(listener_tasks),
                condition,
            )

        # This listener's sequence, for any gate that follows it.
        assembly.method_to_sequence[method_name] = sequence
