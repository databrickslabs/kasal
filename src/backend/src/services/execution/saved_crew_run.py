"""Start a run of a SAVED crew from its id (``POST /crews/{crew_id}/run``).

``POST /executions`` takes the full ``agents_yaml``/``tasks_yaml`` — the browser
builds them from the canvas. A caller without a canvas (the headless ``kasal``
CLI, a script, CI) has only the crew's id, so the projection is done here, on
the server, from the crew's CURRENT rows. That is the same projection the
trigger queue, MCP/A2A and resume use (``catalog.crew_config``), so a run
started by id is the crew as it is saved, with its secrets decrypted on load,
rather than a second client-side reading of the canvas.

"As it is saved" covers the crew's own settings too. The canvas sends the
process type, the manager model and the reasoning settings inside ``inputs``
(``store/crewExecution.ts``), which is where the engine reads them
(``kasal_service`` and ``config_adapter``). Here they come from the crew row,
and a caller may not send them: someone allowed to RUN a crew is not
necessarily allowed to EDIT it, and those keys change how it runs. The same
holds for the engine settings a crew does not save (the tool list, the request
rate, the memory backend, a manager agent, the effort caps) and for the keys
the server writes itself: ``ENGINE_INPUT_KEYS`` is the whole refused set.

The whole crew or nothing. The projection skips an agent or task row it cannot
read, and keys entries by name, so two rows with one name collapse into one.
Either would start a thinner crew than the saved one and report success, so
both are refused, naming the rows.

The run is linked to the crew (``crew_id`` on the config), which is what lets a
resume or a schedule rebuild it from the saved definition later.

Only the caller's workspace is read: a crew of another workspace is "not
found", the same as a deleted one, so the answer does not reveal which ids
exist elsewhere.

Run-level ``model``: it is recorded on the run and is the fallback for the
manager model of a hierarchical crew (``config/manager_config_builder.py``,
``requested_model``). It does NOT replace the model saved on an agent: an agent
is built from its own ``llm`` (``kernel/agent_builder.build_agent_llm``), and
an agent with none gets the engine default (``agent_builder/agent_adapter.py``,
``default_model=DEFAULT_ENGINE_MODEL``), not this value.
"""

import logging
import uuid
from typing import TYPE_CHECKING, Dict, List, Mapping, Optional, Sequence, Union

from sqlalchemy.ext.asyncio import AsyncSession

from src.core.exceptions import BadRequestError, NotFoundError
from src.models.crew import Crew
from src.schemas.execution import CrewConfig
from src.services.catalog.agents import AgentService
from src.services.catalog.crew_config import build_crew_execution_config
from src.services.catalog.crews import CrewService
from src.services.catalog.run_lookup import agent_for_run, crew_for_run, task_for_run
from src.services.catalog.tasks import TaskService
from src.services.execution.service import ExecutionService
from src.utils.user_context import GroupContext

if TYPE_CHECKING:  # the router's type; a service does not depend on FastAPI
    from fastapi import BackgroundTasks

logger = logging.getLogger(__name__)

#: ``inputs`` keys the engine reads as crew settings rather than as values for
#: the ``{placeholders}`` in agent and task text. They come from the saved crew.
CREW_SETTING_INPUTS = ("process", "manager_llm", "reasoning_llm", "reasoning_config")

#: Engine settings that travel in ``inputs`` and that a saved crew does not
#: carry. Each changes how the crew runs, so a caller of this route may not send
#: it either. Where each is read:
#:
#: - ``tools``, ``max_rpm``, ``memory_backend_config``, ``manager_agent``:
#:   ``config_adapter.adapt_config`` (the engine tool list, the request rate,
#:   the memory backend, the manager of a hierarchical crew).
#: - ``execution_effort``, ``resolved_effort``: ``core/llm/effort``
#:   ``apply_effort_to_config`` turns the first into the run's time and
#:   iteration caps and writes the second; ``config_adapter`` reads the second
#:   back, so a caller-made one would set the run's wall clock directly.
#: - ``reasoning``, ``planning``, ``planning_llm``: run switches that
#:   ``agent_builder/execution_runner`` strips before kickoff; ``planning_llm``
#:   is also a model slot for the Auto pick (``config/auto_model``).
ENGINE_ONLY_INPUTS = (
    "tools",
    "max_rpm",
    "memory_backend_config",
    "manager_agent",
    "execution_effort",
    "resolved_effort",
    "reasoning",
    "planning",
    "planning_llm",
)

#: Keys the server writes into a run's inputs itself: the run's name
#: (``ExecutionService.create_execution``), the flow a flow run belongs to, and
#: the trigger chain (``triggers/queue_consumer_service`` stamps both; the
#: emit-on-completion step in ``execution/status`` reads them to cap a chain of
#: runs starting runs). A caller-made value would be overwritten or would
#: forge that bookkeeping.
RUN_BOOKKEEPING_INPUTS = ("run_name", "flow_id", "correlation_id", "trigger_hops")

#: Every ``inputs`` key this route refuses. Anything else is a value for a
#: ``{placeholder}``. The headless CLI checks a copy of this set before it
#: starts a run, so keep it one public name.
ENGINE_INPUT_KEYS = frozenset(
    CREW_SETTING_INPUTS + ENGINE_ONLY_INPUTS + RUN_BOOKKEEPING_INPUTS
)

DEFAULT_PROCESS = "sequential"
HIERARCHICAL_PROCESS = "hierarchical"


def crew_setting_inputs(crew: Crew) -> Dict[str, object]:
    """The crew's saved settings, in the ``inputs`` keys the engine reads.

    The same keys, under the same conditions, as a run started from the canvas:
    the reasoning model and budget only while reasoning is on, the manager
    model only for a hierarchical crew.
    """
    process = crew.process or DEFAULT_PROCESS
    settings: Dict[str, object] = {"process": process}
    if crew.reasoning:
        if crew.reasoning_llm:
            settings["reasoning_llm"] = crew.reasoning_llm
        if crew.reasoning_config:
            settings["reasoning_config"] = crew.reasoning_config
    if process == HIERARCHICAL_PROCESS and crew.manager_llm:
        settings["manager_llm"] = crew.manager_llm
    return settings


def _unique(ids: Optional[Sequence[object]]) -> List[str]:
    """The ids as strings, in order, each once."""
    return list(dict.fromkeys(str(item) for item in ids or []))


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
    ) -> CrewConfig:
        """The run configuration of the saved crew, as it is saved now.

        Raises:
            NotFoundError: the crew is not in the caller's workspace.
            BadRequestError: ``inputs`` names an engine setting
                (``ENGINE_INPUT_KEYS``); or the crew cannot
                be run whole (no agent, no task, a row the workspace cannot
                read, or two rows sharing a name).
        """
        caller_inputs = dict(inputs or {})
        reserved = sorted(key for key in caller_inputs if key in ENGINE_INPUT_KEYS)
        if reserved:
            raise BadRequestError(
                f"These inputs are engine settings, not values for the crew's "
                f"placeholders, and cannot be sent with a run: "
                f"{', '.join(reserved)}. A saved crew runs with the settings "
                "saved on it; change them on the crew and save it."
            )

        crew = await crew_for_run(
            CrewService(self.session), crew_id, group_context, logger
        )
        if crew is None:
            raise NotFoundError("Crew not found")

        agents_yaml, tasks_yaml = await build_crew_execution_config(
            self.session, crew, group_context
        )
        if not agents_yaml or not tasks_yaml:
            missing = "agents" if not agents_yaml else "tasks"
            raise BadRequestError(
                f"Crew '{crew.name}' cannot be run: it has no {missing}. "
                "Add at least one agent and one task and save the crew."
            )
        await self._require_whole_crew(crew, agents_yaml, tasks_yaml, group_context)

        return CrewConfig(
            agents_yaml=agents_yaml,
            tasks_yaml=tasks_yaml,
            inputs={**caller_inputs, **crew_setting_inputs(crew)},
            reasoning=bool(crew.reasoning),
            model=model or None,
            execution_type="crew",
            crew_id=str(crew.id),
        )

    async def _require_whole_crew(
        self,
        crew: Crew,
        agents_yaml: Mapping[str, Mapping[str, object]],
        tasks_yaml: Mapping[str, Mapping[str, object]],
        group_context: GroupContext,
    ) -> None:
        """Refuse a projection that lost an agent or a task of the crew."""
        agent_service = AgentService(self.session)
        task_service = TaskService(self.session)
        problems: List[str] = []

        projected = {str(entry.get("id")) for entry in agents_yaml.values()}
        for agent_id in _unique(crew.agent_ids):
            if agent_id in projected:
                continue
            row = await agent_for_run(agent_service, agent_id, group_context, logger)
            problems.append(
                f"agent {agent_id} no longer exists"
                if row is None
                else f"agent {agent_id} has the same name as another agent "
                f"of the crew ('{row.name or row.role}')"
            )

        projected = {str(entry.get("id")) for entry in tasks_yaml.values()}
        for task_id in _unique(crew.task_ids):
            if task_id in projected:
                continue
            task = await task_for_run(task_service, task_id, group_context, logger)
            problems.append(
                f"task {task_id} no longer exists"
                if task is None
                else f"task {task_id} has the same name as another task "
                f"of the crew ('{task.name}')"
            )

        if problems:
            raise BadRequestError(
                f"Crew '{crew.name}' cannot be run as it is saved: "
                f"{'; '.join(problems)}. Open the crew, fix it and save it."
            )

    async def start(
        self,
        crew_id: Union[uuid.UUID, str],
        group_context: GroupContext,
        inputs: Optional[Mapping[str, object]] = None,
        model: Optional[str] = None,
        background_tasks: Optional["BackgroundTasks"] = None,
    ) -> Dict[str, object]:
        """Start the run and return what ``POST /executions`` returns."""
        config = await self.build_config(crew_id, group_context, inputs, model)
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
