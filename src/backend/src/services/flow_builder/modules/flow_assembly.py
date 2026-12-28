"""What the method builders of one flow class share while it is assembled.

``FlowBuilder._create_dynamic_flow`` used to be one 1,200-line function whose
loops all wrote into the same local dicts. Those dicts are this object now, and
each loop is a function in its own module (``flow_crew_methods``,
``flow_gate_methods``, ``flow_router_methods``) that receives it.
"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Optional

from src.core.logger import LoggerManager
from src.services.flow_builder.checkpoint_identity import compute_crew_identity
from src.services.flow_builder.checkpoint_skip import CrewSkipPolicy
from src.services.flow_builder.modules.flow_crew_run import CallbackFactory
from src.services.flow_builder.modules.flow_methods import FlowMethodFactory

logger = LoggerManager.get_instance().flow

#: A flow's stored configuration, as the builder receives it.
FlowConfig = dict[str, object]
#: One starting-point crew, as ``FlowProcessorManager.process_starting_points``
#: returns it: (method name, task ids, task objects, crew name, crew row).
StartingPoint = tuple[str, Sequence[object], list[object], str, object]
#: One listener crew, as ``FlowProcessorManager.process_listeners`` returns it:
#: (method name, crew id, task ids, task objects, crew name, the task ids it
#: listens to, condition type, crew row).
ListenerCrew = tuple[
    str, str, Sequence[object], list[object], str, Sequence[object], str, object
]


def default_start_method(starting_points: Sequence[StartingPoint]) -> str:
    """The method a connection with no resolvable source falls back to."""
    return starting_points[0][0] if starting_points else "starting_point_0"


@dataclass
class FlowAssembly:
    """The class members being collected, and what every builder needs to add one.

    ``factory`` and ``create_execution_callbacks`` are handed in by the builder
    rather than imported here, so the builder stays the one place that decides
    which factory a flow is built with.
    """

    factory: type[FlowMethodFactory]
    create_execution_callbacks: CallbackFactory
    flow_config: Optional[FlowConfig]
    skip_policy: CrewSkipPolicy
    crew_sequences: Mapping[str, int]
    checkpoint_outputs: Optional[Mapping[str, object]]
    resume_from_crew_sequence: Optional[int]
    callbacks: Optional[dict[str, object]]
    group_context: object
    user_token: Optional[str]
    group_id: Optional[str]
    #: Every built task, by task id: what a router route's task ids resolve to.
    all_tasks: Mapping[str, object] = field(default_factory=dict)
    #: Whether this run continues ITSELF (a gate approved, a pause released)
    #: rather than resuming another run's checkpoint. Only then may a route
    #: crew's stored output be handed back instead of re-running it.
    same_execution: bool = False
    #: The flow class's namespace, in the order the members are created.
    members: dict[str, object] = field(default_factory=dict)
    #: method name -> crew name, published on the class.
    method_crews: dict[str, str] = field(default_factory=dict)
    #: crew name -> content hash, published on the class.
    crew_identities: dict[str, Optional[str]] = field(default_factory=dict)
    #: method name -> crew sequence, for the gates that follow a method. Known
    #: for EVERY crew up front, so a gate behind a listener listed later in the
    #: config still gets its source's real sequence.
    method_to_sequence: dict[str, int] = field(default_factory=dict)

    def __post_init__(self) -> None:
        self.method_to_sequence.update(self.crew_sequences)

    def record_crew(
        self, method_name: str, crew_name: str, tasks: list[object]
    ) -> None:
        """Publish which crew a method runs, and that crew's content hash."""
        self.method_crews[method_name] = crew_name
        self.crew_identities[crew_name] = compute_crew_identity(crew_name, tasks)

    def checkpoint_output(self, crew_name: str) -> object:
        """The stored output of a crew the resume skips, or None."""
        if not self.checkpoint_outputs:
            return None
        output = self.checkpoint_outputs.get(crew_name)
        if output:
            logger.info("  📦 Found checkpoint output for '%s'", crew_name)
        else:
            logger.warning(
                "  ⚠️ No checkpoint output found for '%s' in checkpoint_outputs",
                crew_name,
            )
        return output
