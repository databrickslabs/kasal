"""The inputs of one CREW optimization run.

``CrewRunnerMixin._execute_crew_optimization_sync`` is called with keyword
arguments by ``PromptOptimizationService._run_optimization`` (through
``asyncio.to_thread``). ``CrewOptimizationArgs`` types those keywords and
``CrewOptimizationJob`` is the object the run's steps share, with the derived
caller identity computed once.
"""

import asyncio
from dataclasses import dataclass, field
from typing import Dict, List, NotRequired, Optional, Sequence, TypedDict

from src.utils.user_context import GroupContext


class CrewOptimizationArgs(TypedDict):
    """The keyword arguments of ``_execute_crew_optimization_sync`` (bar ``loop``).

    See ``CrewOptimizationJob`` for what each one is.
    """

    baseline_doc: str
    field_keys: List[str]
    objective: str
    rubric: str
    agents_yaml: Dict[str, Dict[str, object]]
    tasks_yaml: Dict[str, Dict[str, object]]
    target_model: str
    judge_model: str
    reflection_model: str
    max_metric_calls: int
    execution_timeout: int
    registry_uri: str
    prompt_name: str
    crew_id: NotRequired[str]
    cancel_run_id: NotRequired[str]
    group_context: NotRequired[Optional[GroupContext]]
    crew_traces_experiment: NotRequired[str]
    judge_samples: NotRequired[Optional[int]]
    builtin_judges: NotRequired[Sequence[str]]
    label_expectations: NotRequired[Optional[Dict[str, object]]]
    human_requirements: NotRequired[Sequence[str]]


@dataclass
class CrewOptimizationJob:
    """One crew optimization run's inputs.

    ``crew_traces_experiment`` is the experiment to pin on the Databricks
    backend, resolved from the MLflow configuration (Configuration.tsx) by
    the async caller — the source of truth, not a hardcoded default.

    ``human_requirements`` (deduplicated review notes) and
    ``label_expectations`` (the user's confirmed labels) were read by the
    async caller (``labels.operations``) on either backend.
    """

    loop: asyncio.AbstractEventLoop
    baseline_doc: str
    field_keys: List[str]
    objective: str
    rubric: str
    agents_yaml: Dict[str, Dict[str, object]]
    tasks_yaml: Dict[str, Dict[str, object]]
    target_model: str
    judge_model: str
    reflection_model: str
    max_metric_calls: int
    execution_timeout: int
    registry_uri: str
    prompt_name: str
    crew_id: str = ""
    cancel_run_id: str = ""
    group_context: Optional[GroupContext] = None
    crew_traces_experiment: str = ""
    judge_samples: Optional[int] = None
    builtin_judges: Sequence[str] = ()
    label_expectations: Optional[Dict[str, object]] = None
    human_requirements: Sequence[str] = ()
    user_token: Optional[str] = field(init=False, default=None)
    group_id: Optional[str] = field(init=False, default=None)

    def __post_init__(self) -> None:
        self.user_token = (
            getattr(self.group_context, "access_token", None)
            if self.group_context
            else None
        )
        self.group_id = getattr(self.group_context, "primary_group_id", None)
