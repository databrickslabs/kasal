"""Start a run of a SAVED crew from its id (``POST /crews/{crew_id}/run``).

``POST /executions`` takes the full ``agents_yaml``/``tasks_yaml`` — the browser
builds them from the canvas. A caller without a canvas (the headless ``kasal``
CLI, a script, CI) has only the crew's id, so the projection is done on the
server, from the crew's CURRENT rows: a run started by id is the crew as it is
saved, with its secrets decrypted on load, rather than a second client-side
reading of the canvas.

The projection itself is ``catalog.crew_run_config.saved_crew_run_config``,
which a schedule, a trigger event and MCP / A2A call too, so a saved crew runs
one way however it is started: with the settings saved on it (process, manager
model, reasoning), whole or not at all, linked to its crew, and with no engine
setting taken from the caller's inputs. Its docstring has the rules; the names
are re-exported here because this is where callers of the route look for them.

Run-level ``model``: it is recorded on the run and is the fallback for the
manager model of a hierarchical crew (``config/manager_config_builder.py``,
``requested_model``). It does NOT replace the model saved on an agent: an agent
is built from its own ``llm`` (``kernel/agent_builder.build_agent_llm``), and
an agent with none gets the engine default (``agent_builder/agent_adapter.py``,
``default_model=DEFAULT_ENGINE_MODEL``), not this value.
"""

import logging
import uuid
from typing import TYPE_CHECKING, Dict, Mapping, Optional, Union

from sqlalchemy.ext.asyncio import AsyncSession

from src.schemas.execution import CrewConfig
from src.services.catalog.crew_run_config import (
    CREW_SETTING_INPUTS,
    ENGINE_INPUT_KEYS,
    ENGINE_ONLY_INPUTS,
    RUN_BOOKKEEPING_INPUTS,
    crew_setting_inputs,
    saved_crew_run_config,
)
from src.services.execution.service import ExecutionService
from src.utils.user_context import GroupContext

if TYPE_CHECKING:  # the router's type; a service does not depend on FastAPI
    from fastapi import BackgroundTasks

logger = logging.getLogger(__name__)

__all__ = [
    "CREW_SETTING_INPUTS",
    "ENGINE_INPUT_KEYS",
    "ENGINE_ONLY_INPUTS",
    "RUN_BOOKKEEPING_INPUTS",
    "SavedCrewRunService",
    "crew_setting_inputs",
]


class SavedCrewRunService:
    """Projects a saved crew into a run configuration and starts it."""

    def __init__(self, session: AsyncSession):
        self.session = session

    async def build_config(
        self,
        crew_id: Union[uuid.UUID, str],
        group_context: GroupContext,
        inputs: Optional[Mapping[str, object]] = None,
        model: Optional[str] = None,
        run_timeout_seconds: Optional[int] = None,
    ) -> CrewConfig:
        """The run configuration of the saved crew, as it is saved now.

        Raises:
            NotFoundError: the crew is not in the caller's workspace.
            BadRequestError: ``inputs`` names an engine setting
                (``ENGINE_INPUT_KEYS``); or the crew cannot
                be run whole (no agent, no task, a row the workspace cannot
                read, or two rows sharing a name).
        """
        return await saved_crew_run_config(
            self.session, crew_id, group_context, inputs, model, run_timeout_seconds
        )

    async def start(
        self,
        crew_id: Union[uuid.UUID, str],
        group_context: GroupContext,
        inputs: Optional[Mapping[str, object]] = None,
        model: Optional[str] = None,
        background_tasks: Optional["BackgroundTasks"] = None,
        run_timeout_seconds: Optional[int] = None,
    ) -> Dict[str, object]:
        """Start the run and return what ``POST /executions`` returns."""
        config = await self.build_config(
            crew_id, group_context, inputs, model, run_timeout_seconds
        )
        created: Dict[str, object] = await ExecutionService(
            session=self.session
        ).create_execution(
            config=config,
            background_tasks=background_tasks,
            group_context=group_context,
        )
        logger.info(
            "Started saved crew %s as run %s (group=%s)",
            crew_id,
            created.get("execution_id"),
            group_context.primary_group_id,
        )
        return created
