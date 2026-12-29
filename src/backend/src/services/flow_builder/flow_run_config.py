"""The parts of a flow run that are about its config and its response, not the DB.

``FlowRunnerService`` normalizes the flow id it is given, builds the flow data a
dynamic flow runs from, makes sure a saved flow's config has starting points,
and shapes the response a finished run returns. None of that touches a session,
so it lives here.
"""

import uuid
from collections.abc import Mapping, MutableMapping, Sized
from typing import Optional, Protocol, Union, runtime_checkable

from src.core.exceptions import BadRequestError
from src.core.logger import LoggerManager
from src.schemas.flow_execution import FlowExecutionStatus

logger = LoggerManager.get_instance().flow

#: A run's config: nodes, edges, flow_config and the run's settings.
RunConfig = MutableMapping[str, object]
#: What a run step returns: ``success`` and its ``result`` or ``error``.
RunOutcome = dict[str, object]


def _count(value: object) -> int:
    return len(value) if isinstance(value, Sized) else 0


def _section(value: object) -> dict[str, object]:
    return value if isinstance(value, dict) else {}


def log_run_config(config: Optional[Mapping[str, object]]) -> None:
    """One line on what the run was given (keys and sizes, never values)."""
    if not config:
        return
    logger.info(
        "run_flow: config keys %s, %d nodes, %d edges, flow_config present: %s",
        list(config.keys()),
        _count(config.get("nodes", [])),
        _count(config.get("edges", [])),
        "flow_config" in config,
    )


def parse_flow_id(
    flow_id: Optional[Union[uuid.UUID, str]],
) -> Optional[uuid.UUID]:
    """The flow id as a UUID; a malformed string is a bad request."""
    if not isinstance(flow_id, str):
        return flow_id
    try:
        parsed = uuid.UUID(flow_id)
    except ValueError as e:
        # The caller's input, not a server fault: a warning, and a 400.
        logger.warning("Invalid UUID format for flow_id: %s", flow_id)
        raise BadRequestError(
            detail=f"Invalid UUID format: {str(e)}",
        ) from e
    logger.info("Converted string flow_id to UUID: %s", parsed)
    return parsed


def config_flow_id(config: Mapping[str, object]) -> Optional[uuid.UUID]:
    """The flow id the config carries, when the caller passed none (else ignored)."""
    flow_id_str = config["flow_id"]
    try:
        flow_id = uuid.UUID(str(flow_id_str)) if flow_id_str is not None else None
    except ValueError:
        flow_id = None
    if flow_id is None:
        logger.warning("Invalid flow_id in config: %s, ignoring", flow_id_str)
        return None
    logger.info("Using flow_id from config: %s", flow_id)
    return flow_id


def dynamic_flow_data(job_id: str, config: Mapping[str, object]) -> dict[str, object]:
    """The flow data a dynamic flow runs from: the canvas and flow_config it was sent.

    The flow_config is the one the frontend built (buildFlowConfiguration):
    listeners, actions and startingPoints in the simple format.
    """
    flow_config = config.get("flow_config", {})
    section = _section(flow_config)
    nodes = config.get("nodes", [])
    listeners = _count(section.get("listeners", []))
    logger.info(
        "Using flow_config from frontend with %d listeners, %d actions, and %d "
        "starting points",
        listeners,
        _count(section.get("actions", [])),
        _count(section.get("startingPoints", [])),
    )
    flow_data: dict[str, object] = {
        "id": None,
        "name": f"Dynamic Flow {job_id[:8]}",
        "crew_id": None,
        "nodes": nodes,
        "edges": config.get("edges", []),
        "flow_config": flow_config,
    }
    logger.info(
        "Constructed flow_data for dynamic flow with %d nodes and %d listeners",
        _count(nodes),
        listeners,
    )
    return flow_data


def log_saved_flow_config(config: Mapping[str, object]) -> None:
    """What the config holds BEFORE the saved flow is loaded from the database."""
    logger.info(
        "[_run_flow_execution] Config keys before DB load: %s", list(config.keys())
    )
    logger.info(
        "[_run_flow_execution] Has nodes in config: %s",
        "nodes" in config and bool(config.get("nodes")),
    )
    logger.info(
        "[_run_flow_execution] Has flow_config in config: %s", "flow_config" in config
    )
    if "flow_config" in config:
        logger.info(
            "[_run_flow_execution] flow_config keys from frontend: %s",
            list(_section(config.get("flow_config", {})).keys()),
        )


def ensure_starting_points(config: RunConfig) -> None:
    """CRITICAL: give flow_config startingPoints, from nodes/edges, when it has none.

    The starting nodes are the ones no edge points at.
    """
    if "nodes" not in config or "edges" not in config:
        return
    flow_config = _section(config.get("flow_config", {}))
    existing = flow_config.get("startingPoints")
    if existing:
        logger.info("flow_config already has %d startingPoints", _count(existing))
        return
    logger.warning("flow_config missing startingPoints - building from nodes/edges")
    nodes = _records(config["nodes"])
    edges = _records(config["edges"])
    starting_node_ids = list(
        {node["id"] for node in nodes} - {edge["target"] for edge in edges}
    )
    logger.info(
        "Identified %d starting nodes: %s", len(starting_node_ids), starting_node_ids
    )
    starting_points = [
        {
            "nodeId": node_id,
            "nodeType": node.get("type", "unknown"),
            "nodeData": node.get("data", {}),
        }
        for node_id in starting_node_ids
        if (node := next((n for n in nodes if n["id"] == node_id), None))
    ]
    if "flow_config" not in config:
        config["flow_config"] = {}
    target = config["flow_config"]
    if isinstance(target, dict):
        target["startingPoints"] = starting_points
        target["nodes"] = config["nodes"]
        target["edges"] = config["edges"]
    logger.info(
        "Built startingPoints for flow_config: %d starting points",
        len(starting_points),
    )


def _records(value: object) -> list[dict[str, object]]:
    """A canvas list (nodes or edges): its dict entries."""
    if not isinstance(value, list):
        return []
    return [entry for entry in value if isinstance(entry, dict)]


@runtime_checkable
class _ToDict(Protocol):
    def to_dict(self) -> dict[str, object]: ...


def result_as_dict(result_data: object) -> dict[str, object]:
    """The run's result as the dictionary the execution record stores."""
    if isinstance(result_data, dict):
        return result_data
    logger.warning(
        "Expected result to be a dictionary, got %s. Converting to dict.",
        type(result_data),
    )
    try:
        if isinstance(result_data, _ToDict):
            return result_data.to_dict()
        if hasattr(result_data, "__dict__"):
            return dict(vars(result_data))
        return {"content": str(result_data)}
    except Exception as conv_error:
        logger.error(
            "Error converting result to dictionary: %s. Using fallback.",
            conv_error,
            exc_info=True,
        )
        return {"content": str(result_data)}


def error_text(result: Mapping[str, object], default: str) -> str:
    """The error a failed kickoff reported (BackendFlow always reports a str)."""
    error = result.get("error", default)
    return error if isinstance(error, str) else str(error)


def completed_outcome(
    result_data: object, execution_id: int, flow_uuid: object
) -> RunOutcome:
    """A step's success: its result, and the checkpoint uuid when it has one."""
    outcome: RunOutcome = {
        "success": True,
        "result": result_data,
        "execution_id": execution_id,
    }
    # Include flow_uuid for checkpoint/resume functionality
    if flow_uuid:
        outcome["flow_uuid"] = flow_uuid
    return outcome


def run_response(
    job_id: str, execution_id: object, flow_result: Optional[dict[str, object]]
) -> dict[str, object]:
    """What ``run_flow`` returns for a finished (or paused) run."""
    if flow_result and flow_result.get("success"):
        # Paused for HITL approval: the pause result passes through as is.
        if flow_result.get("hitl_paused") or flow_result.get("paused_for_approval"):
            logger.info("🚦 run_flow: Passing through HITL pause result for %s", job_id)
            return flow_result
        response: dict[str, object] = {
            "job_id": job_id,
            "execution_id": execution_id,
            "status": FlowExecutionStatus.COMPLETED,
            "result": flow_result.get("result"),
            "message": "Flow execution completed",
        }
        # Include flow_uuid for checkpoint/resume functionality
        if flow_result.get("flow_uuid"):
            response["flow_uuid"] = flow_result.get("flow_uuid")
        return response
    error_msg = (
        flow_result.get("error", "Unknown error")
        if flow_result
        else "No result returned"
    )
    return {
        "job_id": job_id,
        "execution_id": execution_id,
        "status": FlowExecutionStatus.FAILED,
        "error": error_msg,
        "message": f"Flow execution failed: {error_msg}",
    }
