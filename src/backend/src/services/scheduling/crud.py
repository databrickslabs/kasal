"""Reading, updating, deleting and toggling one schedule.

The ``*_with_group_check`` methods are scoped to the caller's teamspace: a
schedule of another teamspace is reported as not found, so the API never
confirms that another tenant's schedule exists. The unscoped variants serve
callers that already hold the schedule's id from a scoped read.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Dict, Optional

from src.core.exceptions import BadRequestError, KasalError, NotFoundError
from src.models.schedule import Schedule
from src.schemas.schedule import ScheduleResponse, ScheduleUpdate, ToggleResponse
from src.utils.user_context import GroupContext

if TYPE_CHECKING:
    from src.repositories.schedule_repository import ScheduleRepository

logger = logging.getLogger(__name__)


def _not_found(schedule_id: int) -> NotFoundError:
    return NotFoundError(detail=f"Schedule with ID {schedule_id} not found")


class SchedulerCrudMixin:
    """The single-schedule operations of ``SchedulerService``, over its repository."""

    repository: "ScheduleRepository"

    async def _owned_schedule(
        self, schedule_id: int, group_context: Optional[GroupContext]
    ) -> Schedule:
        """The schedule, if it exists and belongs to the context's teamspace.

        Raises:
            NotFoundError: no such schedule, or it belongs to another teamspace
        """
        schedule = await self.repository.find_by_id(schedule_id)
        if not schedule:
            raise _not_found(schedule_id)
        if (
            group_context
            and group_context.primary_group_id
            and schedule.group_id != group_context.primary_group_id
        ):
            raise _not_found(schedule_id)
        return schedule

    async def get_schedule_by_id_with_group_check(
        self, schedule_id: int, group_context: Optional[GroupContext] = None
    ) -> ScheduleResponse:
        """
        Get a schedule by ID with group isolation.

        Raises:
            NotFoundError: If schedule not found or doesn't belong to group
        """
        schedule = await self._owned_schedule(schedule_id, group_context)
        return ScheduleResponse.model_validate(schedule)

    async def update_schedule(
        self, schedule_id: int, schedule_data: ScheduleUpdate
    ) -> ScheduleResponse:
        """
        Update a schedule.

        Raises:
            NotFoundError: If schedule not found
            BadRequestError: If the cron expression is invalid
            KasalError: If the update fails
        """
        try:
            # Only the fields the caller sent: an omitted timezone or flow_id
            # keeps its stored value instead of being reset to the default.
            schedule = await self.repository.update(
                schedule_id, schedule_data.model_dump(exclude_unset=True)
            )
            if not schedule:
                raise _not_found(schedule_id)

            return ScheduleResponse.model_validate(schedule)
        except KasalError:
            raise
        except ValueError as e:
            logger.warning("Invalid cron expression: %s", e)
            raise BadRequestError(detail=f"Invalid cron expression: {str(e)}") from e
        except Exception as e:
            logger.exception("Failed to update schedule: %s", e)
            raise KasalError(detail=f"Failed to update schedule: {str(e)}") from e

    async def update_schedule_with_group_check(
        self,
        schedule_id: int,
        schedule_data: ScheduleUpdate,
        group_context: Optional[GroupContext] = None,
    ) -> ScheduleResponse:
        """
        Update a schedule with group isolation.

        Raises:
            NotFoundError: If schedule not found or doesn't belong to group
            BadRequestError: If the cron expression is invalid
            KasalError: If the update fails
        """
        try:
            await self._owned_schedule(schedule_id, group_context)
            # Only the fields the caller sent (see update_schedule).
            schedule = await self.repository.update(
                schedule_id, schedule_data.model_dump(exclude_unset=True)
            )
            return ScheduleResponse.model_validate(schedule)
        except KasalError:
            raise
        except ValueError as e:
            logger.warning("Invalid cron expression: %s", e)
            raise BadRequestError(detail=f"Invalid cron expression: {str(e)}") from e
        except Exception as e:
            logger.exception("Failed to update schedule: %s", e)
            raise KasalError(detail=f"Failed to update schedule: {str(e)}") from e

    async def delete_schedule(self, schedule_id: int) -> Dict[str, str]:
        """
        Delete a schedule.

        Raises:
            NotFoundError: If schedule not found
            KasalError: If deletion fails
        """
        try:
            deleted = await self.repository.delete(schedule_id)
            if not deleted:
                raise _not_found(schedule_id)

            return {"message": "Schedule deleted successfully"}
        except KasalError:
            raise
        except Exception as e:
            logger.exception("Failed to delete schedule: %s", e)
            raise KasalError(detail=f"Failed to delete schedule: {str(e)}") from e

    async def delete_schedule_with_group_check(
        self, schedule_id: int, group_context: Optional[GroupContext] = None
    ) -> Dict[str, str]:
        """
        Delete a schedule with group isolation.

        Raises:
            NotFoundError: If schedule not found or doesn't belong to group
            KasalError: If deletion fails
        """
        try:
            await self._owned_schedule(schedule_id, group_context)
            await self.repository.delete(schedule_id)
            return {"message": "Schedule deleted successfully"}
        except KasalError:
            raise
        except Exception as e:
            logger.exception("Failed to delete schedule: %s", e)
            raise KasalError(detail=f"Failed to delete schedule: {str(e)}") from e

    async def toggle_schedule(self, schedule_id: int) -> ToggleResponse:
        """
        Toggle a schedule's active state.

        Raises:
            NotFoundError: If schedule not found
            KasalError: If the toggle fails
        """
        try:
            schedule = await self.repository.toggle_active(schedule_id)
            if not schedule:
                raise _not_found(schedule_id)

            return ToggleResponse.model_validate(schedule)
        except KasalError:
            raise
        except Exception as e:
            logger.exception("Failed to toggle schedule: %s", e)
            raise KasalError(detail=f"Failed to toggle schedule: {str(e)}") from e

    async def toggle_schedule_with_group_check(
        self, schedule_id: int, group_context: Optional[GroupContext] = None
    ) -> ToggleResponse:
        """
        Toggle a schedule's active state with group isolation.

        Raises:
            NotFoundError: If schedule not found or doesn't belong to group
            KasalError: If the toggle fails
        """
        try:
            await self._owned_schedule(schedule_id, group_context)
            schedule = await self.repository.toggle_active(schedule_id)
            return ToggleResponse.model_validate(schedule)
        except KasalError:
            raise
        except Exception as e:
            logger.exception("Failed to toggle schedule: %s", e)
            raise KasalError(detail=f"Failed to toggle schedule: {str(e)}") from e
