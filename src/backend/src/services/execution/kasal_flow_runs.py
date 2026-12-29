"""Flow runs started from ``KasalExecutionService``, and reads of them.

``run_flow_execution`` resolves the flow's definition — the nodes and edges it is
handed, or a saved flow's, loaded from the database — names the flow and its
workspace on the run's config, and starts ``KasalFlowService.run_flow`` on a
session of its own. A failure marks the run FAILED and is answered as
``{"success": False, ...}``, not raised: the caller started a background run.
"""

from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass
from typing import Dict, List, Optional, Union

from sqlalchemy.ext.asyncio import AsyncSession

from src.core.logger import LoggerManager
from src.db.session import routed_scoped_session
from src.models.execution_status import ExecutionStatus
from src.models.flow import Flow
from src.services.execution.status import ExecutionStatusService
from src.services.flow_builder.kasal_flow_service import KasalFlowService
from src.utils.user_context import GroupContext

crew_logger = LoggerManager.get_instance().crew


def _flow_logger() -> logging.Logger:
    return LoggerManager.get_instance().flow


def _flow_failure(job_id: str, error: str) -> Dict[str, object]:
    return {"success": False, "error": error, "job_id": job_id}


def _copy_flow_definition(
    execution_config: Dict[str, object], flow: Flow, flow_id: str
) -> None:
    """Copy the stored flow's nodes, edges and flow_config onto the run's config."""
    if flow.nodes:
        execution_config["nodes"] = flow.nodes
        crew_logger.info(
            "Loaded %d nodes from repository for flow %s", len(flow.nodes), flow_id
        )
    if flow.edges:
        execution_config["edges"] = flow.edges
        crew_logger.info(
            "Loaded %d edges from repository for flow %s", len(flow.edges), flow_id
        )
    if flow.flow_config:
        execution_config["flow_config"] = flow.flow_config
        crew_logger.info("Loaded flow_config from repository for flow %s", flow_id)


async def _load_stored_flow(
    execution_config: Dict[str, object],
    flow_id: str,
    group_context: Optional[GroupContext],
    job_id: str,
) -> Optional[Dict[str, object]]:
    """Load a saved flow's definition into the run's config.

    Returns the failure to report when the flow cannot be read, else None. Any
    error reading it is that failure: the run has not started, so there is
    nothing to clean up, and the caller answers it instead of raising.
    """
    _flow_logger().info(
        "No nodes provided but flow_id exists: %s. Loading flow data from repository",
        flow_id,
    )
    try:
        from src.services.flow_builder.flow_service import FlowService

        async with routed_scoped_session() as db:
            flow = await FlowService(db).get_flow_for_execution(flow_id, group_context)
            if not flow:
                crew_logger.error("Flow with ID %s not found in repository", flow_id)
                return _flow_failure(job_id, f"Flow with ID {flow_id} not found")
            _copy_flow_definition(execution_config, flow, flow_id)
    except Exception as e:
        crew_logger.error(
            "Error loading flow data from repository: %s", e, exc_info=True
        )
        return _flow_failure(job_id, f"Error loading flow data: {str(e)}")
    return None


def _stamp_flow_scope(
    execution_config: Dict[str, object],
    flow_id: Optional[str],
    group_context: Optional[GroupContext],
) -> None:
    """Name the flow and its workspace on the run's config."""
    if flow_id:
        execution_config["flow_id"] = flow_id
    if group_context:
        execution_config["group_context"] = group_context
        # For background task API key loading
        execution_config["group_id"] = group_context.primary_group_id


def _checkpoint_uuid(value: object) -> Optional[str]:
    """The engine state id to resume from (``flow_uuid``), as a string."""
    return None if value is None else str(value)


def _resume_source(value: object) -> Optional[Union[int, str]]:
    """The run to resume from: its row id (int) or its job id (str), as given."""
    if value is None or isinstance(value, (int, str)):
        return value
    return str(value)


def _crew_sequence(value: object) -> Optional[int]:
    """The crew sequence to resume from; a non-numeric one fails the run."""
    if value is None or isinstance(value, int):
        return value
    return int(str(value))


@dataclass(frozen=True)
class _FlowStart:
    """One flow run, as ``KasalFlowService.run_flow`` is started with it."""

    job_id: str
    flow_id: Optional[str]
    config: Dict[str, object]
    group_context: Optional[GroupContext]
    resume_from_flow_uuid: Optional[str]
    resume_from_execution_id: Optional[Union[int, str]]
    resume_from_crew_sequence: Optional[int]

    @classmethod
    def of(
        cls,
        job_id: str,
        flow_id: Optional[str],
        config: Dict[str, object],
        group_context: Optional[GroupContext],
    ) -> _FlowStart:
        """The start of a run whose config may name a checkpoint to resume from."""
        return cls(
            job_id=job_id,
            flow_id=flow_id,
            config=config,
            group_context=group_context,
            resume_from_flow_uuid=_checkpoint_uuid(config.get("resume_from_flow_uuid")),
            resume_from_execution_id=_resume_source(
                config.get("resume_from_execution_id")
            ),
            resume_from_crew_sequence=_crew_sequence(
                config.get("resume_from_crew_sequence")
            ),
        )

    def log_start(self) -> None:
        flow_logger = _flow_logger()
        if not self.resume_from_flow_uuid:
            flow_logger.info("Starting flow execution for job_id: %s", self.job_id)
            return
        flow_logger.info(
            "Starting flow execution for job_id: %s (RESUMING from checkpoint %s)",
            self.job_id,
            self.resume_from_flow_uuid,
        )
        if self.resume_from_crew_sequence is not None:
            flow_logger.info(
                "Resume from crew sequence: %s (will skip crews up to this sequence)",
                self.resume_from_crew_sequence,
            )

    async def run(self, session: AsyncSession) -> Dict[str, object]:
        """Start the flow on ``session``; a failure marks the run FAILED."""
        flow_logger = _flow_logger()
        flow_service = KasalFlowService(session)
        # Set group context in UserContext for API key loading
        if self.group_context:
            from src.utils.user_context import UserContext

            UserContext.set_group_context(self.group_context)
            flow_logger.info(
                "Set group context for flow execution: group_id=%s",
                self.group_context.primary_group_id,
            )
        try:
            # Extract user token from group context for OBO authentication
            user_token = self.group_context.access_token if self.group_context else None
            self.log_start()
            # Run the flow with process isolation
            result = await flow_service.run_flow(
                flow_id=self.flow_id,
                job_id=self.job_id,
                config=self.config,
                group_context=self.group_context,
                user_token=user_token,
                resume_from_flow_uuid=self.resume_from_flow_uuid,
                resume_from_execution_id=self.resume_from_execution_id,
                resume_from_crew_sequence=self.resume_from_crew_sequence,
            )
            flow_logger.info(
                "Flow execution started successfully (process isolated): %s", result
            )
            return result
        except Exception as e:
            flow_logger.error("Error running flow execution: %s", e, exc_info=True)
            # Update status to FAILED - reuse the existing session
            await ExecutionStatusService.update_status(
                job_id=self.job_id,
                status=ExecutionStatus.FAILED.value,
                message=f"Flow execution failed: {str(e)}",
                session=session,
            )
            return {"success": False, "error": str(e), "job_id": self.job_id}


def _definition_failure(
    job_id: str, flow_id: Optional[str], nodes: Optional[List[Dict[str, object]]]
) -> Optional[Dict[str, object]]:
    """The failure for a run with neither a saved flow nor nodes, else None."""
    if nodes or flow_id:
        return None
    _flow_logger().error("No flow_id or nodes provided, cannot execute flow")
    return _flow_failure(
        job_id, "Either flow_id or nodes must be provided for flow execution"
    )


class KasalFlowRunsMixin:
    """The flow API of ``KasalExecutionService``."""

    async def run_flow_execution(
        self,
        flow_id: Optional[str] = None,
        nodes: Optional[List[Dict[str, object]]] = None,
        edges: Optional[List[Dict[str, object]]] = None,
        job_id: Optional[str] = None,
        config: Optional[Dict[str, object]] = None,
        group_context: Optional[GroupContext] = None,
    ) -> Dict[str, object]:
        """
        Run a flow execution with the provided configuration.
        This method handles all flow data loading and execution preparation.

        Args:
            flow_id: Optional ID of flow to execute
            nodes: Optional list of nodes for a dynamic flow
            edges: Optional list of edges for a dynamic flow
            job_id: Optional job ID for tracking the execution
            config: Optional configuration parameters
            group_context: Group context for multi-tenant isolation

        Returns:
            Dictionary with execution result
        """
        flow_logger = _flow_logger()
        flow_logger.info(
            "Running flow execution with flow_id=%s, job_id=%s", flow_id, job_id
        )
        if not job_id:
            job_id = str(uuid.uuid4())
            flow_logger.info("Generated random job_id: %s", job_id)

        try:
            execution_config = config or {}
            # A saved flow named without its nodes: load them from the database
            if flow_id and (not nodes or not isinstance(nodes, list)):
                failure = await _load_stored_flow(
                    execution_config, flow_id, group_context, job_id
                )
                if failure:
                    return failure
            failure = _definition_failure(job_id, flow_id, nodes)
            if failure:
                return failure
            if nodes:
                flow_logger.info("Adding %d nodes to execution config", len(nodes))
                execution_config["nodes"] = nodes
                execution_config["edges"] = edges or []
            _stamp_flow_scope(execution_config, flow_id, group_context)
            start = _FlowStart.of(job_id, flow_id, execution_config, group_context)
            # A SEPARATE session from the flow-config read above, deliberately:
            # run_flow() makes an LLM call (execution-name generation) and then
            # spawns the flow engine, so one session spanning both would pin a
            # connection — the shared one, on SQLite — for the whole run.
            async with routed_scoped_session() as session:
                return await start.run(session)
        except Exception as e:
            flow_logger.error(
                "Unexpected error in run_flow_execution: %s", e, exc_info=True
            )
            await ExecutionStatusService.update_status(
                job_id=job_id,
                status=ExecutionStatus.FAILED.value,
                message=f"Unexpected error in flow execution: {str(e)}",
            )
            return {"success": False, "error": str(e), "job_id": job_id}

    async def get_flow_execution(self, execution_id: int) -> Dict[str, object]:
        """
        Get details of a specific flow execution.

        Args:
            execution_id: ID of the flow execution to retrieve

        Returns:
            Dictionary with execution details
        """
        crew_logger.info("Getting flow execution %s", execution_id)
        async with routed_scoped_session() as session:
            return await KasalFlowService(session).get_flow_execution(execution_id)

    async def get_flow_executions_by_flow(self, flow_id: str) -> Dict[str, object]:
        """
        Get all executions for a specific flow.

        Args:
            flow_id: ID of the flow to get executions for

        Returns:
            Dictionary with list of executions
        """
        crew_logger.info("Getting executions for flow %s", flow_id)
        async with routed_scoped_session() as session:
            return await KasalFlowService(session).get_flow_executions_by_flow(flow_id)
