"""The flow class's HITL gates: a pause for human approval between two crews.

A gate is declared one of two ways, and both end in the same gate method
(``FlowMethodFactory.create_hitl_gate_method``):

- on a CONNECTION: ``edge.data.hitl.enabled`` on the edge into a listener crew;
  the listener then listens to the gate instead of to its source crew.
- as a NODE: a ``hitlGateNode`` on the canvas, placed after a crew.

Both were inline in ``FlowBuilder._create_dynamic_flow``.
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
from src.services.flow_builder.modules.flow_class_state import (
    config_records,
    record,
)

logger = LoggerManager.get_instance().flow

#: How long a gate waits by default before its timeout action: 24 hours.
DEFAULT_GATE_TIMEOUT_SECONDS = 86400


def edge_gate_config(hitl: Mapping[str, object], step_name: str) -> dict[str, object]:
    """The gate config for an approval set on a connection."""
    gate_config = {
        # WHAT is being gated. Without these the approval card falls back to
        # its tool wording and asks the reader to approve "a tool" for what is
        # actually a flow step. The card is shared with tool approval on
        # purpose, so the gate has to say which kind it is.
        "kind": "flow_gate",
        "step_name": step_name,
        "message": hitl.get("message", "Please review and approve to continue"),
        "timeout_seconds": hitl.get("timeout_seconds", DEFAULT_GATE_TIMEOUT_SECONDS),
        "timeout_action": hitl.get("timeout_action", "auto_reject"),
        "require_comment": hitl.get("require_comment", False),
        "allowed_approvers": hitl.get("allowed_approvers", []),
    }
    return gate_config


def node_gate_config(node_data: Mapping[str, object]) -> dict[str, object]:
    """The gate config for a ``hitlGateNode`` on the canvas."""
    gate_config = {
        "kind": "flow_gate",
        "step_name": node_data.get("label") or node_data.get("name") or "",
        "message": node_data.get("message", "Approval required to proceed"),
        "timeout_seconds": node_data.get(
            "timeout_seconds", DEFAULT_GATE_TIMEOUT_SECONDS
        ),
        "timeout_action": node_data.get("timeout_action", "auto_reject"),
        "require_comment": node_data.get("require_comment", False),
        "allowed_approvers": node_data.get("allowed_approvers", []),
    }
    return gate_config


def _approval_edge(
    assembly: FlowAssembly, crew_id: str, task_ids: Sequence[object]
) -> Optional[dict[str, object]]:
    """The approval-enabled connection into this listener crew, if there is one.

    An edge's target can be a node id like ``crew-{crewId}-{timestamp}``, a
    UUID node id whose ``data.crewId`` names the crew, the crew id itself, or
    one of the crew's task ids.
    """
    node_crews: dict[str, object] = {}
    for node in config_records(assembly.flow_config, "nodes"):
        node_id = node.get("id", "")
        node_crew_id = record(node.get("data")).get("crewId", "")
        if isinstance(node_id, str) and node_id and node_crew_id:
            node_crews[node_id] = node_crew_id

    own_task_ids = {str(task_id) for task_id in task_ids}
    for edge in config_records(assembly.flow_config, "edges"):
        hitl = record(record(edge.get("data")).get("hitl"))
        target = edge.get("target", "")
        target_id = target if isinstance(target, str) else ""
        target_crew_id = node_crews.get(target_id, "")
        targets_this_crew = (
            target_id == crew_id
            or crew_id in target_id
            or target_crew_id == crew_id
            or target_id in own_task_ids
        )
        if targets_this_crew and hitl.get("enabled", False):
            logger.info(
                "  🚦 Found HITL-enabled edge to this listener: %s",
                edge.get("id", "unknown"),
            )
            logger.info(
                "     Edge target: %s, Resolved crew: %s, Listener crew_id: %s",
                target_id,
                target_crew_id,
                crew_id,
            )
            # Key names only: the values include the approvers' email addresses.
            logger.info("     HITL config keys: %s", sorted(hitl))
            return edge
    return None


def add_connection_gate(
    assembly: FlowAssembly,
    *,
    crew_id: str,
    task_ids: Sequence[object],
    crew_name: str,
    source_method: str,
    target_sequence: int,
) -> Optional[str]:
    """Add the gate on this listener's incoming connection, if it has one.

    Returns the gate method's name, which the listener then listens to instead
    of ``source_method``, or None when the connection has no approval.
    """
    edge = _approval_edge(assembly, crew_id, task_ids)
    if edge is None:
        return None

    edge_id = str(edge.get("id", f"edge_{crew_id}"))
    gate_config = edge_gate_config(
        record(record(edge.get("data")).get("hitl")), crew_name
    )
    # The SOURCE crew's sequence: the crew that completed BEFORE the gate, not
    # the listener behind it. The approval resumes from sequence + 1.
    source_sequence = assembly.method_to_sequence.get(source_method, 1)

    gate_method_name = f"hitl_gate_edge_{edge_id}"
    logger.info("  🚦 Creating HITL gate method: %s", gate_method_name)
    logger.info(
        "     Gate listens to: %s (sequence: %s)", source_method, source_sequence
    )
    logger.info("     Gate config keys: %s", sorted(gate_config))
    logger.info(
        "     ⚠️  IMPORTANT: Using SOURCE crew sequence (%s), NOT target crew "
        "sequence (%s)",
        source_sequence,
        target_sequence,
    )
    assembly.members[gate_method_name] = assembly.factory.create_hitl_gate_method(
        method_name=gate_method_name,
        gate_node_id=edge_id,
        gate_config=gate_config,
        previous_method_name=source_method,
        crew_sequence=source_sequence,
        callbacks=assembly.callbacks,
        group_context=assembly.group_context,
    )
    logger.info("  ✅ Created HITL gate method '%s' for edge", gate_method_name)
    return gate_method_name


def _crew_row_id(crew_data: object) -> Optional[str]:
    """The id of the crew row a starting point carries, as text.

    ``FlowProcessorManager`` hands over the ORM row (``crew_repo.get``), and
    older callers a dict. This read ``crew_data.get("id")``, which raised
    AttributeError on the ORM row and failed the whole build for a gate whose
    source was not one of the crew's task ids.
    """
    if isinstance(crew_data, Mapping):
        row_id = crew_data.get("id")
    else:
        row_id = getattr(crew_data, "id", None)
    return None if row_id is None else str(row_id)


def _gate_source_method(
    node_id: str,
    edges: list[dict[str, object]],
    starting_points: Sequence[StartingPoint],
    listener_crews: Sequence[ListenerCrew],
) -> Optional[str]:
    """The crew method a gate node's incoming connection comes from."""
    incoming = [edge for edge in edges if edge.get("target") == node_id]
    if not incoming:
        return None
    source = incoming[0].get("source", "")

    for method_name, task_ids, _tasks, _crew_name, crew_data in starting_points:
        if source in [str(task_id) for task_id in task_ids]:
            return method_name
        if crew_data and source == _crew_row_id(crew_data):
            return method_name

    for method_name, crew_id, task_ids, *_rest in listener_crews:
        if source in [str(task_id) for task_id in task_ids]:
            return method_name
        if source == crew_id:
            return method_name
    return None


def add_gate_node_methods(
    assembly: FlowAssembly,
    starting_points: Sequence[StartingPoint],
    listener_crews: Sequence[ListenerCrew],
    fallback_sequence: int,
) -> int:
    """Add a gate method for every ``hitlGateNode``; returns how many were added."""
    edges = config_records(assembly.flow_config, "edges")
    added = 0
    for node in config_records(assembly.flow_config, "nodes"):
        if node.get("type", "") != "hitlGateNode":
            continue
        node_id = str(node.get("id", ""))
        gate_config = node_gate_config(record(node.get("data")))

        previous_method_name = _gate_source_method(
            node_id, edges, starting_points, listener_crews
        )
        if not previous_method_name:
            logger.warning(
                "HITL gate %s has no incoming connection - using default start method",
                node_id,
            )
            previous_method_name = default_start_method(starting_points)

        gate_method_name = f"hitl_gate_{node_id}"
        logger.info(
            "Creating HITL gate method: %s listening to %s",
            gate_method_name,
            previous_method_name,
        )
        assembly.members[gate_method_name] = assembly.factory.create_hitl_gate_method(
            method_name=gate_method_name,
            gate_node_id=node_id,
            gate_config=gate_config,
            previous_method_name=previous_method_name,
            crew_sequence=assembly.method_to_sequence.get(
                previous_method_name, fallback_sequence
            ),
            callbacks=assembly.callbacks,
            group_context=assembly.group_context,
        )
        logger.info("  ✅ Created HITL gate method '%s'", gate_method_name)
        added += 1
    return added
