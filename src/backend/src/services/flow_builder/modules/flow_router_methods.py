"""The flow class's routers, and the listener that runs each of their routes.

A router listens to one crew, evaluates the conditions its author wrote, and
names the route (or routes) to take; each route's crew runs in a route listener
(``route_listener.route_listener_factory``). Both were inline in
``FlowBuilder._create_dynamic_flow``.

A condition is user-written text, so evaluating it can fail in the ways an
expression fails: ``CONDITION_ERRORS``. Those are recorded against the route and
the router carries on. Anything else is a bug in Kasal, not in the condition,
and is no longer caught here: these handlers used to catch every exception and
return "no route", so a crash in building the evaluation context ended the flow
as COMPLETED with half its crews never run, and nothing said why.
"""

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Final, Optional, Union

from src.core.logger import LoggerManager
from src.services.flow_builder.modules.connection_approval import route_approval_gates
from src.services.flow_builder.modules.flow_assembly import FlowAssembly
from src.services.flow_builder.modules.flow_class_state import record
from src.services.flow_builder.modules.flow_conditions import report_no_route
from src.services.flow_builder.modules.flow_eval_context import (
    build_eval_context,
    coerce_scalar_value,
)
from src.services.flow_builder.modules.route_listener import route_listener_factory
from src.services.flow_builder.modules.router_dependencies import (
    resolve_router_upstream,
    route_method_name,
)
from src.services.flow_builder.runtime import router
from src.utils.safe_eval import UnsafeExpressionError, safe_eval

logger = LoggerManager.get_instance().flow

#: One router as the flow config stores it.
RouterConfig = dict[str, object]
#: What a router method returns: one route, every route that matched, or none.
RouteChoice = Union[str, list[str], None]

#: The one route name that means "when nothing else matched". A wire value
#: shared with the frontend (flowConfigBuilder.DEFAULT_ROUTE_NAME).
DEFAULT_ROUTE: Final[str] = "default"

#: Bare names a router condition may call. They mirror the safe numeric and
#: string helpers in the evaluation context; safe_eval rejects everything else.
FLOW_CONDITION_CALLS: Final = frozenset(
    {"int", "float", "str", "bool", "len", "abs", "min", "max", "where"}
)

#: What evaluating one user-written condition can raise: a construct safe_eval
#: refuses (UnsafeExpressionError, a ValueError), text that does not parse, an
#: operation the values do not support, or an expression nested too deeply.
CONDITION_ERRORS: Final = (
    UnsafeExpressionError,
    SyntaxError,
    ArithmeticError,
    LookupError,
    TypeError,
    ValueError,
    AttributeError,
    RecursionError,
)


def pick_legacy_route(
    condition_value: object, route_names: Optional[Iterable[str]]
) -> str:
    """Select a route by value when a router has no condition expression.

    Coerces ``condition_value`` first (so a crew that emitted the field as
    ``"true"``/``"True"`` routes identically to a JSON bool), then matches:
    exact route-name equality, then bool to a named route (success/true,
    failed/false/failure). Falls back to the first route.
    """
    value = coerce_scalar_value(condition_value)
    names = list(route_names or [])
    for route_name in names:
        if value == route_name:
            return route_name
        if value is True and route_name in ("success", "true"):
            return route_name
        if value is False and route_name in ("failed", "false", "failure"):
            return route_name
    return names[0] if names else "default"


def route_task_methods(routers: Sequence[RouterConfig]) -> dict[str, str]:
    """Each route's target task id -> the route-listener method that runs it.

    A listener wired after a router branch (a final "report" crew listening to
    both branch crews) lists those branch tasks in its listen targets. Without
    this map its resolution finds no match and falls back to the start method,
    so the listener fires in PARALLEL with the router instead of after the
    branch. The naming is ``route_method_name``, the same function the route
    listeners are created with.
    """
    methods: dict[str, str] = {}
    for index, router_config in enumerate(routers):
        router_name = str(router_config.get("name", f"router_{index}"))
        for route_name, route_tasks in record(router_config.get("routes")).items():
            route_method = route_method_name(router_name, route_name, index)
            for task in route_tasks if isinstance(route_tasks, list) else []:
                task_id = task.get("id") if isinstance(task, dict) else None
                if task_id is not None:
                    methods[str(task_id)] = route_method
    if methods:
        logger.info("  Router route target task→method map: %s", methods)
    return methods


def _evaluate(condition: object, eval_context: dict[str, object]) -> bool:
    """Whether one condition holds; raises one of ``CONDITION_ERRORS`` if it cannot say."""
    if not isinstance(condition, str):
        raise UnsafeExpressionError("Expression must be a string")
    return bool(
        safe_eval(condition, eval_context, allowed_call_names=FLOW_CONDITION_CALLS)
    )


def _log_context(eval_context: dict[str, object]) -> None:
    logger.info("Context keys: %s", list(eval_context))
    logger.info("State contents: %s", eval_context.get("state", {}))


def _matching_routes(
    router_method_name: str,
    route_conditions: dict[str, object],
    routes: dict[str, object],
    eval_context: dict[str, object],
) -> RouteChoice:
    """Evaluate EVERY route's condition and return all that hold.

    This used to return on the first true condition, so a batch holding both
    politics and sports ran only whichever route came first in the dict: an
    ordering-dependent coin flip the author never chose. The runtime emits each
    returned name as its own signal, so a list runs every matching branch.
    """
    logger.info(
        "Evaluating per-route conditions for routes: %s", list(route_conditions)
    )
    _log_context(eval_context)

    outcomes: list[tuple[str, str, object]] = []
    matched: list[str] = []
    for route_name, condition in route_conditions.items():
        if not condition:
            continue
        text = condition if isinstance(condition, str) else repr(condition)
        logger.info("Evaluating condition for route '%s': %s", route_name, text)
        try:
            holds = _evaluate(condition, eval_context)
        except CONDITION_ERRORS as error:
            logger.warning(
                "Error evaluating condition for route '%s': %s", route_name, error
            )
            outcomes.append(
                (route_name, text, f"ERROR {type(error).__name__}: {error}")
            )
            continue
        logger.info("Route '%s' condition evaluated to: %s", route_name, holds)
        outcomes.append((route_name, text, holds))
        if holds:
            logger.info("Router %s taking route: %s", router_method_name, route_name)
            matched.append(route_name)

    if matched:
        logger.info(
            "Router %s taking %d route(s): %s",
            router_method_name,
            len(matched),
            matched,
        )
        # ONE match returns the bare name: the common case, and the shape
        # checkpoints, method outputs and logs already read. Only a genuine
        # multi-match returns a list.
        return matched[0] if len(matched) == 1 else matched

    # Nothing matched. Say so ONCE, loudly, with what the state held: whoever
    # wrote these conditions could not see state while writing them, and this
    # is the only moment they can.
    has_default = DEFAULT_ROUTE in routes
    report_no_route(
        router_method_name,
        outcomes,
        eval_context.get("state"),
        has_default=has_default,
    )
    return DEFAULT_ROUTE if has_default else None


def _legacy_condition_route(
    router_method_name: str,
    condition: object,
    routes: dict[str, object],
    eval_context: dict[str, object],
) -> Optional[str]:
    """One condition for the whole router (deprecated, still supported).

    True takes the first route; False, or a condition that cannot be
    evaluated, takes none and the flow stops there.
    """
    logger.info("Evaluating legacy condition: %s", condition)
    _log_context(eval_context)
    try:
        holds = _evaluate(condition, eval_context)
    except CONDITION_ERRORS as error:
        logger.warning(
            "Router %s condition could not be evaluated (%s: %s) - no route "
            "taken (flow stops)",
            router_method_name,
            type(error).__name__,
            error,
        )
        return None
    logger.info("Condition evaluated to: %s", holds)
    if not holds:
        logger.info("Router %s condition False, no route taken", router_method_name)
        return None
    route = next(iter(routes), "default")
    logger.info("Router %s condition True, taking route: %s", router_method_name, route)
    return route


def _legacy_value(
    flow: object,
    args: tuple[object, ...],
    kwargs: Mapping[str, object],
    field_name: str,
) -> object:
    """The value a router with no condition routes on.

    From, in order: the keyword the previous method passed, the flow state, or
    the previous method's result.
    """
    if kwargs and field_name in kwargs:
        return kwargs.get(field_name)
    state = getattr(flow, "state", None)
    if hasattr(state, field_name):
        return getattr(state, field_name)
    if isinstance(state, dict) and field_name in state:
        return state.get(field_name)
    if args:
        result = args[0]
        if hasattr(result, field_name):
            return getattr(result, field_name)
        if isinstance(result, dict) and field_name in result:
            return result.get(field_name)
    return None


@dataclass(frozen=True)
class RouterSpec:
    """One router, read out of its config once."""

    config: RouterConfig
    name: str
    index: int
    routes: dict[str, object]
    #: The legacy single condition for the whole router, if it has one.
    condition: object
    #: route name -> its condition (the current form).
    route_conditions: dict[str, object]
    #: What a router with no condition routes on, by value.
    condition_field: str
    #: The method the router waits for.
    listens_to: str

    @property
    def method_name(self) -> str:
        return f"router_{self.name}_{self.index}"

    @classmethod
    def read(
        cls,
        config: RouterConfig,
        index: int,
        crew_to_method: dict[str, str],
        default_method: str,
    ) -> "RouterSpec":
        return cls(
            config=config,
            name=str(config.get("name", f"router_{index}")),
            index=index,
            routes=record(config.get("routes")),
            condition=config.get("condition"),
            route_conditions=record(config.get("routeConditions")),
            condition_field=str(config.get("conditionField", "success")),
            # The crew the router waits for, resolved into the method built for it.
            listens_to=resolve_router_upstream(config, crew_to_method, default_method),
        )


def make_router_method(spec: RouterSpec) -> object:
    """The router method: it listens to ``spec.listens_to`` and names the route(s)."""
    name = spec.method_name

    @router(spec.listens_to)
    def route_method(self: object, *args: object, **kwargs: object) -> RouteChoice:
        logger.info("Router %s evaluating condition", name)
        if spec.route_conditions:
            return _matching_routes(
                name,
                spec.route_conditions,
                spec.routes,
                build_eval_context(self, args, kwargs),
            )
        if spec.condition:
            return _legacy_condition_route(
                name,
                spec.condition,
                spec.routes,
                build_eval_context(self, args, kwargs),
            )
        # Legacy value matching. Coercion ("true"/"True" -> bool) and bool
        # routing live in pick_legacy_route, so a string-form boolean routes.
        chosen = pick_legacy_route(
            _legacy_value(self, args, kwargs, spec.condition_field), list(spec.routes)
        )
        logger.info("Router %s taking route (legacy match): %s", name, chosen)
        return chosen

    route_method.__name__ = name
    route_method.__qualname__ = name
    # Every route this router COULD emit. The runtime subtracts the ones it
    # took to work out which route listeners can never fire this turn, so an
    # AND join downstream stops waiting for branches that were not chosen.
    route_method._kasal_routes = list(spec.routes)
    # The runtime re-wraps ``_meth`` when it binds a method and takes the name
    # from it, so the inner function needs the name too.
    if hasattr(route_method, "_meth"):
        route_method._meth.__name__ = name
        route_method._meth.__qualname__ = name
    return route_method


def _route_crew_name(route_tasks: list[dict[str, object]]) -> Optional[str]:
    """The crew a route runs, as its first task names it."""
    if not route_tasks:
        return None
    name = route_tasks[0].get("crewName") or route_tasks[0].get("crew_name")
    return str(name) if name else None


def _route_listener(
    assembly: FlowAssembly,
    spec: RouterSpec,
    route_name: str,
    route_tasks: list[dict[str, object]],
    task_objects: list[object],
) -> object:
    """The listener that runs one route's crew once the router picks it."""
    crew_name = _route_crew_name(route_tasks)
    replay_output = (
        assembly.checkpoint_outputs.get(crew_name)
        if assembly.same_execution and crew_name and assembly.checkpoint_outputs
        else None
    )
    return route_listener_factory(
        task_objects,
        route_method_name(spec.name, route_name, spec.index),
        assembly.callbacks,
        assembly.group_context,
        route_name,
        crew_name,
        spec.listens_to,
        route_approval_gates(
            assembly.flow_config or {},
            spec.config,
            route_tasks,
            crew_name,
            spec.listens_to,
            assembly.method_to_sequence.get(spec.listens_to, 1),
            assembly.callbacks,
            assembly.group_context,
        ),
        replay_output,
    )


def _add_route_listeners(
    assembly: FlowAssembly, spec: RouterSpec, sequence: int
) -> int:
    """One listener per route that has runnable tasks; returns the last sequence."""
    for route_name, value in spec.routes.items():
        route_tasks = (
            [task for task in value if isinstance(task, dict)]
            if isinstance(value, list)
            else []
        )
        logger.info(
            "Creating route listener for route '%s' with %d tasks",
            route_name,
            len(route_tasks),
        )
        logger.info("  Route tasks: %s", route_tasks)
        logger.info("  All tasks available: %s", list(assembly.all_tasks))
        task_ids = [task.get("id") for task in route_tasks]
        task_objects = [
            assembly.all_tasks[task_id]
            for task_id in task_ids
            if isinstance(task_id, str) and task_id in assembly.all_tasks
        ]
        logger.info("  Found %d task objects for route listener", len(task_objects))
        if not task_objects:
            continue

        listener_name = route_method_name(spec.name, route_name, spec.index)
        assembly.members[listener_name] = _route_listener(
            assembly, spec, route_name, route_tasks, task_objects
        )
        sequence += 1
        assembly.method_to_sequence[listener_name] = sequence
        logger.info(
            "Created route listener %s for crew '%s' listening to router '%s' for "
            "route '%s'",
            listener_name,
            _route_crew_name(route_tasks),
            spec.method_name,
            route_name,
        )
    return sequence


def add_router_methods(
    assembly: FlowAssembly,
    routers: Sequence[RouterConfig],
    crew_to_method: dict[str, str],
    *,
    default_method: str,
    sequence: int,
) -> dict[str, str]:
    """Add every router and its route listeners.

    Returns router method -> the method it waits for, for
    ``validate_router_upstreams`` once every method exists.
    """
    dependencies: dict[str, str] = {}
    for index, config in enumerate(routers):
        spec = RouterSpec.read(config, index, crew_to_method, default_method)
        logger.info("[ROUTER DEBUG] Creating router %s", spec.method_name)
        logger.info("[ROUTER DEBUG]   routes: %s", spec.routes)
        logger.info(
            "[ROUTER DEBUG]   route_conditions (full dict): %s", spec.route_conditions
        )
        logger.info("[ROUTER DEBUG]   condition_expr (legacy): %s", spec.condition)
        logger.info(
            "[ROUTER DEBUG]   listenToCrewId: %s -> %s",
            config.get("listenToCrewId"),
            spec.listens_to,
        )
        assembly.members[spec.method_name] = make_router_method(spec)
        dependencies[spec.method_name] = spec.listens_to
        logger.info(
            "Created router method %s with routes: %s",
            spec.method_name,
            list(spec.routes),
        )
        sequence = _add_route_listeners(assembly, spec, sequence)
    return dependencies
