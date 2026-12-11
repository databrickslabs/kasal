"""A SAVED crew, as the complete configuration of a run of it.

Every launcher that starts a crew from its id (``POST /crews/{crew_id}/run``, a
schedule, a trigger event, MCP / A2A) calls ``saved_crew_run_config``. It lives
in the catalog because all of it is a reading of the crew's saved definition:
which rows it has, whether they can all be read, and the settings saved on it.
Starting the run is the launcher's business (``execution``, ``scheduling``,
``triggers``, ``external``), and each of those already imports the catalog.

"As it is saved" covers the crew's own settings. The canvas sends the process
type, the manager model and the reasoning settings inside ``inputs``
(``store/crewExecution.ts``), which is where the engine reads them
(``kasal_service`` and ``config_adapter``). Here they come from the crew row,
and a caller may not send them: someone allowed to RUN a crew is not
necessarily allowed to EDIT it, and those keys change how it runs. The same
holds for the engine settings a crew does not save (the tool list, the request
rate, the memory backend, a manager agent, the effort caps) and for the keys
the server writes itself: ``ENGINE_INPUT_KEYS`` is the whole refused set.

The whole crew or nothing. The projection (``crew_config``) skips an agent or
task row it cannot read, and keys entries by name, so two rows with one name
collapse into one. Either would start a thinner crew than the saved one and
report success, so both are refused, naming the rows.

The run is linked to the crew (``crew_id`` on the config), which is what lets a
resume or a schedule rebuild it from the saved definition later, and an emit
rule match it when it completes.

Only the caller's workspace is read: a crew of another workspace is "not
found", the same as a deleted one, so the answer does not reveal which ids
exist elsewhere.

The three refusals are three exception types, so a launcher can answer each in
its own way (an HTTP status, a schedule turned off, a dead-lettered event, a
protocol error). Each is also the ``NotFoundError`` / ``BadRequestError`` the
HTTP route answers with. A database error is none of them and propagates.
"""

import logging
import uuid
from typing import Dict, List, Mapping, Optional, Sequence, Union

from sqlalchemy.ext.asyncio import AsyncSession

from src.core.exceptions import BadRequestError, NotFoundError
from src.models.crew import Crew
from src.schemas.execution import CrewConfig
from src.services.catalog.agents import AgentService
from src.services.catalog.crew_config import build_crew_execution_config
from src.services.catalog.crews import CrewService
from src.services.catalog.run_lookup import agent_for_run, crew_for_run, task_for_run
from src.services.catalog.tasks import TaskService
from src.utils.user_context import GroupContext

logger = logging.getLogger(__name__)

#: ``inputs`` keys the engine reads as crew settings rather than as values for
#: the ``{placeholders}`` in agent and task text. They come from the saved crew.
CREW_SETTING_INPUTS = ("process", "manager_llm", "reasoning_llm", "reasoning_config")

#: Engine settings that travel in ``inputs`` and that a saved crew does not
#: carry. Each changes how the crew runs, so a caller may not send it either.
#: Where each is read:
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
#: the trigger chain (``triggers/queue_consumer_service`` stamps both on the
#: run's record; the emit-on-completion step in ``execution/status`` reads them
#: to cap a chain of runs starting runs). A caller-made value would be
#: overwritten or would forge that bookkeeping.
RUN_BOOKKEEPING_INPUTS = ("run_name", "flow_id", "correlation_id", "trigger_hops")

#: Every ``inputs`` key a run of a saved crew refuses. Anything else is a value
#: for a ``{placeholder}``. The headless CLI checks a copy of this set before
#: it starts a run, so keep it one public name.
ENGINE_INPUT_KEYS = frozenset(
    CREW_SETTING_INPUTS + ENGINE_ONLY_INPUTS + RUN_BOOKKEEPING_INPUTS
)

DEFAULT_PROCESS = "sequential"
HIERARCHICAL_PROCESS = "hierarchical"


class SavedCrewNotFound(NotFoundError):
    """The crew is not in the caller's workspace (deleted, or another's)."""


class SavedCrewNotRunnable(BadRequestError):
    """The crew is there, but cannot be run whole as it is saved."""


class EngineInputsRefused(BadRequestError):
    """The caller's inputs name an engine setting (``ENGINE_INPUT_KEYS``)."""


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


def engine_inputs_in(inputs: Optional[Mapping[str, object]]) -> List[str]:
    """The keys of ``inputs`` that are engine settings, sorted."""
    return sorted(key for key in inputs or {} if key in ENGINE_INPUT_KEYS)


def without_engine_inputs(inputs: Optional[Mapping[str, object]]) -> Dict[str, object]:
    """A copy of ``inputs`` holding only values for the crew's placeholders.

    For a launcher whose stored inputs are a copy of an earlier run's (a
    schedule made from a canvas run carries that run's ``process`` and the
    rest): the saved crew supplies those now, so the stored ones are dropped
    rather than refused.
    """
    return {
        key: value
        for key, value in (inputs or {}).items()
        if key not in ENGINE_INPUT_KEYS
    }


def _unique(ids: Optional[Sequence[object]]) -> List[str]:
    """The ids as strings, in order, each once."""
    return list(dict.fromkeys(str(item) for item in ids or []))


async def saved_crew_run_config(
    session: AsyncSession,
    crew_id: Union[uuid.UUID, str],
    group_context: Optional[GroupContext],
    inputs: Optional[Mapping[str, object]] = None,
    model: Optional[str] = None,
    run_timeout_seconds: Optional[int] = None,
) -> CrewConfig:
    """The run configuration of the saved crew, as it is saved now.

    Raises:
        EngineInputsRefused: ``inputs`` names an engine setting.
        SavedCrewNotFound: the crew is not in the caller's workspace.
        SavedCrewNotRunnable: the crew cannot be run whole (no agent, no task,
            a row the workspace cannot read, or two rows sharing a name).
    """
    caller_inputs = dict(inputs or {})
    reserved = engine_inputs_in(caller_inputs)
    if reserved:
        raise EngineInputsRefused(
            f"These inputs are engine settings, not values for the crew's "
            f"placeholders, and cannot be sent with a run: "
            f"{', '.join(reserved)}. A saved crew runs with the settings "
            "saved on it; change them on the crew and save it."
        )

    crew = await crew_for_run(CrewService(session), crew_id, group_context, logger)
    if crew is None:
        raise SavedCrewNotFound("Crew not found")

    agents_yaml, tasks_yaml = await build_crew_execution_config(
        session, crew, group_context
    )
    if not agents_yaml or not tasks_yaml:
        missing = "agents" if not agents_yaml else "tasks"
        raise SavedCrewNotRunnable(
            f"Crew '{crew.name}' cannot be run: it has no {missing}. "
            "Add at least one agent and one task and save the crew."
        )
    await _require_whole_crew(session, crew, agents_yaml, tasks_yaml, group_context)

    return CrewConfig(
        agents_yaml=agents_yaml,
        tasks_yaml=tasks_yaml,
        inputs={**caller_inputs, **crew_setting_inputs(crew)},
        reasoning=bool(crew.reasoning),
        model=model or None,
        run_timeout_seconds=run_timeout_seconds,
        execution_type="crew",
        crew_id=str(crew.id),
    )


async def _require_whole_crew(
    session: AsyncSession,
    crew: Crew,
    agents_yaml: Mapping[str, Mapping[str, object]],
    tasks_yaml: Mapping[str, Mapping[str, object]],
    group_context: Optional[GroupContext],
) -> None:
    """Refuse a projection that lost an agent or a task of the crew."""
    agent_service = AgentService(session)
    task_service = TaskService(session)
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
        raise SavedCrewNotRunnable(
            f"Crew '{crew.name}' cannot be run as it is saved: "
            f"{'; '.join(problems)}. Open the crew, fix it and save it."
        )
