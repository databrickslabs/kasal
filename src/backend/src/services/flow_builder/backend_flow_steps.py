"""The steps of a ``BackendFlow`` kickoff that need nothing from the instance.

``BackendFlow.kickoff`` (the run path) and ``BackendFlow.kickoff_async`` share
them: the data an unsaved flow runs from, the config that wins over the stored
flow, the methods that start it, what each method returned, and the value a
finished flow hands back.
"""

import json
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


def merge_config_parts(
    flow_data: MutableMapping[str, object], config: Mapping[str, object]
) -> None:
    """Each of flow_config, nodes and edges the config carries wins (kickoff_async)."""
    if "flow_config" in config:
        logger.info(
            "[kickoff_async] Using flow_config from self._config (has latest updates)"
        )
        flow_data["flow_config"] = config["flow_config"]
    if "nodes" in config:
        flow_data["nodes"] = config["nodes"]
    if "edges" in config:
        edges = config["edges"]
        flow_data["edges"] = edges
        logger.info(
            "[kickoff_async] Merged %d edges from config",
            len(edges) if isinstance(edges, Sized) else 0,
        )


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


def with_cicd_artifacts(engine_flow: object, result_value: object) -> object:
    """``result_value`` with every crew's CI/CD artifacts under ``_cicd_all``.

    The crews accumulate ``cicd_download_url`` entries into
    ``state['_cicd_artifacts']`` as the flow runs; ShowResult shows a download
    button per artifact (Genie Space + Dashboard), not just the last crew's.
    """
    artifacts = _state_artifacts(engine_flow)
    if not artifacts:
        logger.info("[BackendFlow] No CI/CD artifacts found in flow state.")
        return result_value
    try:
        if isinstance(result_value, dict):
            result_value["_cicd_all"] = artifacts
        elif isinstance(result_value, str):
            result_value = _json_with_artifacts(result_value, artifacts)
    except (TypeError, ValueError) as exc:
        # An artifact that does not serialize to JSON.
        logger.warning("[BackendFlow] CI/CD artifact injection failed: %s", exc)
        return result_value
    logger.info(
        "[BackendFlow] Injected %d CI/CD artifacts into flow result: %s",
        len(artifacts),
        [a.get("cicd_type") if isinstance(a, dict) else None for a in artifacts],
    )
    return result_value


def _state_artifacts(engine_flow: object) -> list[object]:
    """The artifacts the flow state accumulated, or ``[]``."""
    state = getattr(engine_flow, "state", None)
    getter = getattr(state, "get", None)
    if not callable(getter):
        return []
    artifacts = getter("_cicd_artifacts")
    return artifacts if isinstance(artifacts, list) else []


def _json_with_artifacts(text: str, artifacts: list[object]) -> str:
    """A JSON result with ``_cicd_all`` added; any other text wrapped as ``_result``."""
    try:
        parsed: object = json.loads(text)
    except ValueError:
        parsed = None
    if isinstance(parsed, dict):
        parsed["_cicd_all"] = artifacts
        return json.dumps(parsed, indent=2)
    return json.dumps({"_result": text, "_cicd_all": artifacts}, indent=2)
