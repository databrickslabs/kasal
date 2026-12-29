"""
Flow processors module for CrewAI flow execution.

This module handles processing of starting points, listeners, and routers in flow
configuration. Each kind lives in its own module under ``flow_processing``; this
is the entry point the flow builder calls.
"""

from collections.abc import Mapping
from typing import Optional

from src.services.flow_builder.modules.flow_processing import (
    listeners,
    routers,
    starting_points,
)
from src.services.flow_builder.modules.flow_processing.listeners import (
    ListenerCrewEntry,
)
from src.services.flow_builder.modules.flow_processing.routers import RouterEntry
from src.services.flow_builder.modules.flow_processing.starting_points import (
    StartingPointCrew,
)
from src.services.flow_builder.modules.flow_processing.task_build import (
    to_uuid as _to_uuid,
)
from src.utils.user_context import GroupContext

__all__ = ["FlowProcessorManager", "_to_uuid"]

_Cfg = dict[str, object]


class FlowProcessorManager:
    """
    Manager for processing flow configuration elements (starting points, listeners, routers).
    """

    @staticmethod
    async def process_starting_points(
        flow_config: _Cfg,
        all_tasks: _Cfg,
        repositories: Optional[_Cfg],
        group_context: Optional[GroupContext] = None,
        callbacks: Optional[Mapping[str, object]] = None,
    ) -> list[StartingPointCrew]:
        """
        Process starting points from flow configuration.

        IMPORTANT: Groups tasks by crew_id. If multiple tasks have the same crew_id,
        they are executed sequentially within a single crew using task.context for dependencies.

        Args:
            flow_config: Flow configuration with starting points
            all_tasks: Dictionary to populate with task objects
            repositories: Dictionary of repositories to load data
            group_context: Group context for multi-tenant isolation
            callbacks: Callbacks for execution monitoring

        Returns:
            List of tuples: (method_name, task_ids, task_objects, crew_name, crew_data)
        """
        return await starting_points.process_starting_points(
            flow_config, all_tasks, repositories, group_context, callbacks
        )

    @staticmethod
    async def process_listeners(
        flow_config: _Cfg,
        all_tasks: _Cfg,
        repositories: Optional[_Cfg],
        group_context: Optional[GroupContext] = None,
        callbacks: Optional[Mapping[str, object]] = None,
    ) -> list[ListenerCrewEntry]:
        """
        Process listeners from flow configuration.

        IMPORTANT: Groups listener tasks by crew_id. If multiple listener entries have the same crew_id,
        they are merged into a single crew that executes all tasks sequentially using task.context.
        This enables crew-level listener orchestration instead of task-level.

        Args:
            flow_config: Flow configuration with listeners
            all_tasks: Dictionary to populate with task objects
            repositories: Dictionary of repositories to load data
            group_context: Group context for multi-tenant isolation
            callbacks: Callbacks for execution monitoring

        Returns:
            List of tuples: (method_name, crew_id, task_ids, task_objects, crew_name,
            listen_to_task_ids, condition_type, crew_data)
            This rich structure allows flow_builder to create proper crew-level listeners.
        """
        return await listeners.process_listeners(
            flow_config, all_tasks, repositories, group_context, callbacks
        )

    @staticmethod
    async def process_routers(
        flow_config: _Cfg,
        all_tasks: _Cfg,
        repositories: Optional[_Cfg],
        group_context: Optional[GroupContext] = None,
        callbacks: Optional[Mapping[str, object]] = None,
    ) -> list[RouterEntry]:
        """
        Process routers from flow configuration.

        Args:
            flow_config: Flow configuration with routers
            all_tasks: Dictionary to populate with task objects
            repositories: Dictionary of repositories to load data
            group_context: Group context for multi-tenant isolation
            callbacks: Callbacks for execution monitoring

        Returns:
            List of tuples (router_method_name, routes_config)
        """
        return await routers.process_routers(
            flow_config, all_tasks, repositories, group_context, callbacks
        )
