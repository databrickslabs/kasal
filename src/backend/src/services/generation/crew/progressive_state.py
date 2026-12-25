"""State threaded through one streamed crew generation, and narrowing accessors.

The plan and the saved rows are plain dicts on purpose: the plan dict is what
``plan_ready`` sends to the client (every key the LLM returned, not only the
ones read here), and a saved row is the repository's serialised record. The
accessors below read those dicts with the types the rest of the code relies
on, so the modules that use them need no ``Any`` of their own.
"""

from dataclasses import dataclass, field
from typing import Dict, List, Mapping, Optional, Tuple

from sqlalchemy.ext.asyncio import AsyncSession

from src.repositories.crew_generator_repository import CrewGeneratorRepository
from src.schemas.crew import CrewStreamingRequest
from src.services.generation.agents import AgentGenerationService
from src.services.generation.crew.progressive_caps import GenerationCaps
from src.services.generation.tasks import TaskGenerationService
from src.services.recipes.recipes import ExemplarDecision
from src.utils.user_context import GroupContext

#: A plan entry (agent or task) as the LLM returned it.
PlanItem = Dict[str, object]

#: A saved agent or task row, as the repository returns it.
Record = Dict[str, object]

#: A plan task together with its position in the plan. The position is what the
#: client maps ``task_detail`` / ``entity_error`` events onto (its skeleton node),
#: so it is NOT the order the tasks are generated in.
IndexedTask = Tuple[int, PlanItem]


def as_text(value: object, default: str = "") -> str:
    """``value`` when it is a string, otherwise ``default``."""
    return value if isinstance(value, str) else default


def text_field(item: Mapping[str, object], key: str, default: str = "") -> str:
    """A string field of a plan entry; a missing or non-string value gives ``default``."""
    return as_text(item.get(key), default)


def str_list(item: Mapping[str, object], key: str) -> List[str]:
    """A list field of a plan entry, keeping its string entries exactly as given."""
    value = item.get(key)
    if not isinstance(value, list):
        return []
    return [entry for entry in value if isinstance(entry, str)]


def name_list(item: Mapping[str, object], key: str) -> List[str]:
    """A list-of-names field of a plan entry: stripped, blanks dropped, [] when absent."""
    value = item.get(key)
    if not isinstance(value, list):
        return []
    stripped = [str(entry).strip() for entry in value if entry]
    return [name for name in stripped if name]


@dataclass(frozen=True)
class GenerationContext:
    """One generation's request and what was decided before planning.

    The model, the caps and the recipe reuse are fixed once planning starts.
    """

    request: CrewStreamingRequest
    group_context: Optional[GroupContext]
    generation_id: str
    model: str
    caps: GenerationCaps
    recipe_decision: Optional[ExemplarDecision]


@dataclass(frozen=True)
class PlanInput:
    """Everything the plan LLM call needs beyond the request itself."""

    caps: GenerationCaps = field(default_factory=GenerationCaps)
    exemplars: str = ""
    mcp_capabilities: Optional[List[Dict[str, object]]] = None


@dataclass
class PlanResult:
    """The plan after shaping, with MCP servers assigned to its tasks."""

    agents: List[PlanItem]
    tasks: List[PlanItem]
    process_type: str
    complexity: str
    mcp_capabilities: List[Dict[str, object]]


@dataclass
class ToolContext:
    """Workspace tools the plan's tasks may be given, resolved once per generation."""

    name_to_id: Dict[str, str] = field(default_factory=dict)
    available_for_llm: List[Dict[str, str]] = field(default_factory=list)


@dataclass
class ProgressiveRun:
    """Mutable state of the agent and task phases.

    ``session`` is the private database session the whole phase commits on. The
    fields that the finishing steps read (the results, the recipe decision) stay
    valid after that session has closed.
    """

    generation_id: str
    request: CrewStreamingRequest
    group_context: Optional[GroupContext]
    model: str
    session: AsyncSession
    repo: CrewGeneratorRepository
    agent_gen_service: AgentGenerationService
    task_gen_service: TaskGenerationService
    plan: PlanResult
    tools: ToolContext
    has_memory: bool
    recipe_decision: Optional[ExemplarDecision]
    tool_id_to_title: Dict[str, str]
    tasks_by_agent: Dict[str, List[IndexedTask]]
    unassigned_tasks: List[IndexedTask]
    agent_results: List[Record] = field(default_factory=list)
    task_results: List[Record] = field(default_factory=list)
    #: Plan-task name -> the tool ids it received, so a task cannot re-take a
    #: tool one of its dependencies already holds.
    tools_by_task: Dict[str, List[str]] = field(default_factory=dict)
    global_task_index: int = 0
