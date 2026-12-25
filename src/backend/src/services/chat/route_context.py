"""What one routed intent needs, gathered once by ``DispatcherService.dispatch``.

The generation and catalog handlers take this instead of the dispatcher itself,
so they can be read and tested without the whole service.
"""

from dataclasses import dataclass
from typing import Dict, List, Mapping, Optional

from src.schemas.dispatcher import DispatcherRequest, IntentType
from src.services.catalog.crews import CrewService
from src.services.flow_builder.flow_service import FlowService
from src.services.generation.agents import AgentGenerationService
from src.services.generation.crews import CrewGenerationService
from src.services.generation.tasks import TaskGenerationService
from src.utils.user_context import GroupContext


@dataclass(frozen=True)
class RouteContext:
    """The resolved inputs of one dispatch, after any intent rewrite."""

    request: DispatcherRequest
    intent: IntentType
    suggested_prompt: Optional[str]
    extracted_info: Mapping[str, object]
    source: Optional[str]
    group_context: Optional[GroupContext]
    effective_tools: List[str]
    mlflow_enabled: bool
    #: The capability router's answer, present only for ``CATALOG_ROUTE``.
    routed: Optional[Dict[str, object]]
    agent_service: AgentGenerationService
    task_service: TaskGenerationService
    crew_service: CrewGenerationService
    catalog_service: CrewService
    flow_service: FlowService
