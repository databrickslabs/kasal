"""The steps of a ``BackendFlow`` kickoff that need nothing from the instance.

``BackendFlow.kickoff`` (the run path) uses them: the data an unsaved flow runs
from, the config that wins over the stored flow, the methods that start it, what
each method returned, and the value a finished flow hands back. The CI/CD
artifacts of every crew are added in the parent (``cicd_artifacts``).
"""

from collections.abc import Mapping, MutableMapping, Sized
from typing import Optional

from src.core.logger import LoggerManager

logger = LoggerManager.get_instance().flow

#: A flow's stored data: id, name, crew, canvas (nodes, edges) and flow_config.
FlowData = dict[str, object]

#: A flow output longer than this has its tail logged too.
_LONG_OUTPUT = 400


def unsaved_flow_data(
    flow_id: object, config: Mapping[str, object], log_prefix: str
) -> Optional[FlowData]:
    """The data an unsaved flow runs from (its canvas is in the config), else None.

    ``None`` means the flow is saved and loads from the database.
    """
    nodes = config.get("nodes")
    if not (isinstance(nodes, Sized) and len(nodes) > 0):
        return None
    logger.info(
        "%sUnsaved flow detected - populating _flow_data from config with %d nodes",
        log_prefix,
        len(nodes),
    )
    data: FlowData = {
        "id": flow_id,
        "name": config.get("name", "Unsaved Flow"),
        "crew_id": config.get("crew_id"),
        "nodes": nodes,
        "edges": config.get("edges", []),
        "flow_config": config.get("flow_config", {}),
    }
    logger.info(
        "%sSuccessfully populated _flow_data from config for unsaved flow", log_prefix
    )
    return data


def merge_flow_config(
    flow_data: MutableMapping[str, object], config: Mapping[str, object]
) -> None:
    """A config carrying flow_config (with its startingPoints) wins, canvas too (kickoff)."""
    if "flow_config" not in config:
        return
    logger.info("[kickoff] Using flow_config from self._config (has latest updates)")
    flow_config = config["flow_config"]
    flow_data["flow_config"] = flow_config
    if "nodes" in config:
        flow_data["nodes"] = config["nodes"]
    if "edges" in config:
        flow_data["edges"] = config["edges"]
    logger.info("[kickoff] Updated flow_data with flow_config from config")
    starting_points = (
        flow_config.get("startingPoints") if isinstance(flow_config, dict) else None
    )
    if isinstance(starting_points, Sized):
        logger.info("[kickoff] flow_config has %d startingPoints", len(starting_points))


def start_method_names(engine_flow: object) -> list[str]:
    """The flow's ``starting_point_*`` methods (every public callable is logged)."""
    start_methods: list[str] = []
    all_methods: list[str] = []
    for attr_name in dir(engine_flow):
        # Skip dunders BEFORE calling getattr: pydantic v2 exposes
        # ``__signature__`` as a class-only descriptor on model instances, so
        # ``getattr(instance, '__signature__')`` raises AttributeError. The
        # ``starting_point_*`` methods we care about are never dunders.
        if attr_name.startswith("_"):
            continue
        if callable(getattr(engine_flow, attr_name, None)):
            all_methods.append(attr_name)
            if attr_name.startswith("starting_point_"):
                start_methods.append(attr_name)
    logger.info("Flow instance type: %s", type(engine_flow))
    logger.info("Total callable methods: %d", len(all_methods))
    logger.info("All methods: %s", all_methods)
    logger.info("Found %d start methods: %s", len(start_methods), start_methods)
    return start_methods


def log_method_outputs(engine_flow: object) -> None:
    """DIAGNOSTIC: what each flow method returned (its size, and a long one's end)."""
    outputs = getattr(engine_flow, "_method_outputs", None)
    if not isinstance(outputs, (list, tuple)):
        return
    logger.info("🔍 DIAGNOSTIC - Flow._method_outputs count: %d", len(outputs))
    for idx, output in enumerate(outputs):
        raw = getattr(output, "raw", None)
        if not raw:
            logger.info(
                "🔍 DIAGNOSTIC - _method_outputs[%d] type: %s, str length: %d",
                idx,
                type(output),
                len(str(output)),
            )
            continue
        raw_str = str(raw)
        logger.info(
            "🔍 DIAGNOSTIC - _method_outputs[%d].raw length: %d", idx, len(raw_str)
        )
        if len(raw_str) > _LONG_OUTPUT:
            logger.info(
                "🔍 DIAGNOSTIC - _method_outputs[%d] END: ...%s", idx, raw_str[-200:]
            )


def flow_result_value(result: object) -> object:
    """A finished flow's result the way crew results are stored: no wrapping.

    A crew output's raw text as it is; a dict or a string as is; anything else
    through ``to_dict()``, its ``__dict__``, or ``str()``.
    """
    if result is None:
        return None
    raw = getattr(result, "raw", None)
    if raw:
        logger.info("Extracted raw output from flow result, length: %d", len(str(raw)))
        return raw
    if isinstance(result, (dict, str)):
        if isinstance(result, dict):
            logger.info("Flow result is already a dictionary")
        else:
            logger.info("Flow result is a string, length: %d", len(result))
        return result
    to_dict = getattr(result, "to_dict", None)
    if callable(to_dict):
        converted: object = to_dict()
        logger.info("Used to_dict() for flow result conversion")
        return converted
    if hasattr(result, "__dict__"):
        logger.info("Used __dict__ for flow result conversion")
        return vars(result)
    logger.info("Used string fallback for flow result conversion")
    return str(result)
