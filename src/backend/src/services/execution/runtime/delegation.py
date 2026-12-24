"""Delegate and ask tools for the hierarchical process.

The manager of a hierarchical crew holds these two tools and hands work to a
coworker by building a ``Task`` for it. They live apart from ``executor`` because
building a task needs ``Task``, and ``Task`` already depends on the executor; a
lower module must not import the one above it.
"""

from collections.abc import Sequence

from pydantic import BaseModel, Field, SkipValidation

from src.services.tools.base import BaseTool

from .agent import BaseAgent
from .plan import plan_scope
from .task import Task


def _find_coworker(agents: Sequence[BaseAgent], coworker: str) -> BaseAgent:
    wanted = coworker.strip().casefold()
    for candidate in agents:
        if candidate.role.strip().casefold() == wanted:
            return candidate
    for candidate in agents:
        if wanted in candidate.role.casefold() or candidate.role.casefold() in wanted:
            return candidate
    raise ValueError(
        f"Coworker {coworker!r} not found. Available: "
        + ", ".join(a.role for a in agents)
    )


def _tools_for_delegate(
    task_tools: Sequence[BaseTool], agent: BaseAgent
) -> list[BaseTool]:
    """Tools a delegated coworker may use: the ORIGINATING task's tools plus the
    coworker's own, de-duplicated.

    In the hierarchical process the manager holds only the delegate/ask tools and
    executes each task by delegating it. The task's own tools (regular tools AND
    MCP tools — both are ``BaseTool`` instances that land in ``task.tools``) are
    attached to the task, not to any agent, so without this they never reach the
    coworker and the tool is silently unusable. Merging keeps whatever the
    coworker was independently given as well.
    """
    combined = list(task_tools or [])
    seen_ids = {id(tool) for tool in combined}
    seen_names = {getattr(tool, "name", None) for tool in combined}
    for tool in getattr(agent, "tools", None) or []:
        if id(tool) in seen_ids or getattr(tool, "name", None) in seen_names:
            continue
        combined.append(tool)
        seen_ids.add(id(tool))
        seen_names.add(getattr(tool, "name", None))
    return combined


class DelegateWorkToolSchema(BaseModel):
    task: str = Field(description="The task to delegate")
    context: str = Field(description="The context for the task")
    coworker: str = Field(description="The role/name of the coworker to delegate to")


class DelegateWorkTool(BaseTool):
    name: str = "Delegate work to coworker"
    description: str = "Delegate a specific task to one of your coworkers."
    args_schema: type[BaseModel] = DelegateWorkToolSchema
    agents: SkipValidation[list[BaseAgent]] = Field(default_factory=list, exclude=True)
    #: Tools of the task the manager is currently executing; handed to whichever
    #: coworker the manager delegates to (see ``_tools_for_delegate``).
    task_tools: SkipValidation[list[BaseTool]] = Field(
        default_factory=list, exclude=True
    )

    def _run(self, task: str, context: str, coworker: str) -> str:
        agent = _find_coworker(self.agents, coworker)
        tools = _tools_for_delegate(self.task_tools, agent)
        delegated = Task(
            description=task,
            expected_output="Your best complete final answer to the task.",
            agent=agent,
            tools=tools,
        )
        # The coworker's task runs on THIS thread and context, so its
        # ``reset_plan()`` would otherwise wipe the manager's plan and hand the
        # manager the coworker's leftovers when control returns.
        with plan_scope():
            return delegated.execute_sync(agent=agent, context=context, tools=tools).raw


class AskQuestionToolSchema(BaseModel):
    question: str = Field(description="The question to ask")
    context: str = Field(description="The context for the question")
    coworker: str = Field(description="The role/name of the coworker to ask")


class AskQuestionTool(BaseTool):
    name: str = "Ask question to coworker"
    description: str = "Ask a specific question to one of your coworkers."
    args_schema: type[BaseModel] = AskQuestionToolSchema
    agents: SkipValidation[list[BaseAgent]] = Field(default_factory=list, exclude=True)
    #: See ``DelegateWorkTool.task_tools`` — a coworker may need the task's tools
    #: to answer.
    task_tools: SkipValidation[list[BaseTool]] = Field(
        default_factory=list, exclude=True
    )

    def _run(self, question: str, context: str, coworker: str) -> str:
        agent = _find_coworker(self.agents, coworker)
        tools = _tools_for_delegate(self.task_tools, agent)
        question_task = Task(
            description=question,
            expected_output="Your best complete answer to the question.",
            agent=agent,
            tools=tools,
        )
        # Scoped for the same reason as DelegateWorkTool: the answering agent's
        # task must not overwrite the asker's plan.
        with plan_scope():
            return question_task.execute_sync(
                agent=agent, context=context, tools=tools
            ).raw


def delegation_tools(
    agents: Sequence[BaseAgent], task_tools: Sequence[BaseTool] | None = None
) -> list[BaseTool]:
    """Build the manager's delegate/ask tools.

    ``task_tools`` are the tools of the task the manager is about to execute; they
    travel to whichever coworker the manager delegates to so per-task tool
    selection (including MCP tools) survives the hierarchical hop.
    """
    roles = ", ".join(a.role for a in agents)
    shared_tools = list(task_tools or [])
    delegate = DelegateWorkTool(agents=list(agents), task_tools=shared_tools)
    delegate.description = (
        "Delegate a specific task to one of the following coworkers: " + roles
    )
    ask = AskQuestionTool(agents=list(agents), task_tools=shared_tools)
    ask.description = (
        "Ask a specific question to one of the following coworkers: " + roles
    )
    return [delegate, ask]
