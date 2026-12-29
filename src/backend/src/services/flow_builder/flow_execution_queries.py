"""Read a flow's executions, scoped to the caller's groups.

An execution that belongs to a group the caller is not a member of is reported
as not found (no cross-tenant IDOR). Both reads answer with a result dict
rather than raising, as the flow execution router expects.
"""

import uuid
from typing import Optional, Union

from src.core.logger import LoggerManager
from src.models.execution_history import ExecutionHistory
from src.services.flow_builder.execution_service import FlowExecutionService

logger = LoggerManager.get_instance().flow


async def get_flow_execution(
    executions: FlowExecutionService,
    execution_id: int,
    group_ids: Optional[list[str]] = None,
) -> dict[str, object]:
    """One flow execution with its node executions."""
    try:
        execution = await executions.get_execution(execution_id)

        if not execution:
            return _not_found(execution_id)

        # SECURITY: enforce tenant isolation. A record that belongs to a
        # group the caller is not a member of is treated as not found.
        if group_ids and execution.group_id and execution.group_id not in group_ids:
            logger.warning(
                "Access denied: flow execution %s belongs to group %s, "
                "caller groups=%s",
                execution_id,
                execution.group_id,
                group_ids,
            )
            return _not_found(execution_id)

        # Get node executions if any
        nodes = await executions.get_node_executions(execution_id)
        details = _execution_details(execution)
        details["nodes"] = [
            {
                "id": node.id,
                "node_id": node.node_id,
                "status": node.status,
                "agent_id": node.agent_id,
                "task_id": node.task_id,
                "result": node.result,
                "error": node.error,
                "created_at": node.created_at,
                "updated_at": node.updated_at,
                "completed_at": node.completed_at,
            }
            for node in nodes
        ]
        return {"success": True, "execution": details}
    except Exception as e:
        logger.error("Error getting flow execution: %s", e, exc_info=True)
        return {"success": False, "error": str(e), "execution_id": execution_id}


async def get_flow_executions_by_flow(
    executions: FlowExecutionService,
    flow_id: Union[uuid.UUID, str],
    group_ids: Optional[list[str]] = None,
) -> dict[str, object]:
    """Every execution of one flow the caller's groups can see."""
    try:
        runs = await executions.get_executions_by_flow(flow_id)

        # SECURITY: drop executions that belong to other tenants.
        if group_ids:
            runs = [
                e
                for e in runs
                if not getattr(e, "group_id", None) or e.group_id in group_ids
            ]

        return {
            "success": True,
            "flow_id": flow_id,
            "executions": [
                {
                    "id": execution.id,
                    "job_id": execution.job_id,
                    "status": execution.status,
                    "created_at": execution.created_at,
                    "completed_at": execution.completed_at,
                }
                for execution in runs
            ],
        }
    except Exception as e:
        logger.error("Error getting flow executions: %s", e, exc_info=True)
        return {"success": False, "error": str(e), "flow_id": flow_id}


def _not_found(execution_id: int) -> dict[str, object]:
    return {
        "success": False,
        "error": f"Flow execution with ID {execution_id} not found",
    }


def _execution_details(execution: ExecutionHistory) -> dict[str, object]:
    return {
        "id": execution.id,
        "flow_id": execution.flow_id,
        "job_id": execution.job_id,
        "status": execution.status,
        "result": execution.result,
        "error": execution.error,
        "created_at": execution.created_at,
        # ExecutionHistory has no updated_at (reading it raised, so every
        # details request failed); the list view omits it too.
        "completed_at": execution.completed_at,
    }
