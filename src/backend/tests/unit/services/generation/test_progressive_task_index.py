"""Regression: ``task_detail`` / ``entity_error`` carry the task's PLAN position.

The client maps each task event onto the skeleton node it drew for that plan
entry (``indexMap.tasks.get(data.index)`` in nodeGenerationHandlers.ts). The
backend used to send a running count of the tasks it had processed. Tasks are
generated agent by agent, so a plan that lists a later agent's task first, or a
failed agent whose tasks were skipped, sent the wrong index and the client drew
one task's details on another task's node.
"""

import json
import re
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

import src.services.generation.crew.progressive as progressive
from src.schemas.crew import CrewStreamingRequest
from src.schemas.task_generation import TaskGenerationResponse
from src.services.generation.crews import CrewGenerationService

_NAME = re.compile(r"named '([^']*)'")
_TASK = re.compile(r"Create a task named '([^']*)'")


def _request(prompt: str) -> CrewStreamingRequest:
    return CrewStreamingRequest(
        prompt=prompt,
        model="m-1",
        auto_execute=False,
        chat_mode_type="research",
    )


def _plan(agents, tasks):
    return json.dumps(
        {
            "complexity": "standard",
            "process_type": "parallel",
            "agents": [{"name": a, "role": "r"} for a in agents],
            "tasks": [
                {"name": t, "assigned_agent": owner, "context": []}
                for t, owner in tasks
            ],
        }
    )


class _Harness:
    """Drives ``create_crew_progressive`` with fake LLM, repositories and session."""

    def __init__(
        self, plan_json, failing_agents=(), failing_tasks=(), all_tasks_fail=False
    ):
        self.plan_json = plan_json
        self.failing_agents = set(failing_agents)
        self.failing_tasks = set(failing_tasks)
        self.all_tasks_fail = all_tasks_fail
        self.events = []
        self._counter = {"agent": 0, "task": 0}

    async def _broadcast(self, job_id, event):
        self.events.append((event.event, event.data))

    async def _generate_agent(self, prompt_text, **kwargs):
        name = _NAME.search(prompt_text).group(1)
        if name in self.failing_agents:
            raise RuntimeError(f"agent {name} failed")
        return {"name": name, "role": "r", "goal": "g", "backstory": "b"}

    async def _generate_task(self, task_request, group_context=None, **kwargs):
        name = _TASK.search(task_request.text).group(1)
        if self.all_tasks_fail or name in self.failing_tasks:
            raise RuntimeError(f"task {name} failed")
        return TaskGenerationResponse(
            name=name,
            description=f"about {name}",
            expected_output="out",
            tools=[],
            llm_guardrail=None,
        )

    async def _create_agent(self, agent_data, group_context=None):
        self._counter["agent"] += 1
        return {**agent_data, "id": f"agent-{self._counter['agent']}"}

    async def _create_task(self, task_data, agent_id, group_context=None):
        self._counter["task"] += 1
        return {**task_data, "id": f"task-{self._counter['task']}", "context": []}

    @asynccontextmanager
    async def _session(self):
        session = MagicMock()
        session.commit = AsyncMock()
        session.rollback = AsyncMock()
        yield session

    def task_events(self, event_name):
        """(task name, plan index) for every task event of one kind, in send order."""
        out = []
        for name, data in self.events:
            if name != event_name:
                continue
            if "task" in data:
                out.append((data["task"]["name"], data["index"]))
            elif data.get("entity_type") == "task":
                out.append((data["name"], data["index"]))
        return out

    async def run(self, prompt):
        svc = CrewGenerationService(MagicMock())
        svc._has_persistent_memory_backend = AsyncMock(return_value=False)
        svc._recipe_decision_isolated = AsyncMock(return_value=None)
        svc._record_recipe_trial_isolated = AsyncMock()
        svc._suggest_genie_space = AsyncMock(return_value=None)

        repo = MagicMock()
        repo.create_single_agent = AsyncMock(side_effect=self._create_agent)
        repo.create_single_task = AsyncMock(side_effect=self._create_task)
        repo.update_task_dependencies = AsyncMock()
        agent_gen = MagicMock()
        agent_gen.generate_agent = AsyncMock(side_effect=self._generate_agent)
        task_gen = MagicMock()
        task_gen.generate_task = AsyncMock(side_effect=self._generate_task)

        sse = MagicMock()
        sse.broadcast_to_job = AsyncMock(side_effect=self._broadcast)
        llm = AsyncMock(return_value=self.plan_json)

        with (
            patch.object(progressive, "sse_manager", sse),
            patch.object(progressive, "TemplateService") as templates,
            patch.object(progressive, "LLMManager") as manager,
            patch.object(progressive, "AgentGenerationService", return_value=agent_gen),
            patch.object(progressive, "TaskGenerationService", return_value=task_gen),
            patch.object(progressive, "CrewGeneratorRepository", return_value=repo),
            patch.object(progressive, "ToolService"),
            patch.object(progressive, "LLMLogService"),
            patch.object(progressive, "LLMLogRepository"),
            patch.object(
                progressive, "describe_selected_mcps", AsyncMock(return_value=[])
            ),
            patch.object(
                progressive, "assign_mcps_to_tasks", AsyncMock(return_value={})
            ),
            patch("src.db.session.get_isolated_db_session", self._session),
            patch("src.db.session.routed_scoped_session", self._session),
            patch(
                "src.db.database_router.is_lakebase_enabled",
                AsyncMock(return_value=False),
            ),
        ):
            templates.get_effective_template_content = AsyncMock(
                return_value="TEMPLATE"
            )
            manager.completion = llm
            await svc.create_crew_progressive(_request(prompt), None, "gen-index")
        return self


@pytest.mark.asyncio
async def test_task_index_is_the_plan_position_when_plan_order_differs_from_agent_order():
    """Draft is plan task 0 (Writer), Gather is plan task 1 (Researcher).

    Generation runs agent by agent, so Gather is generated first. Its event must
    still say index 1, the position the client drew it at.
    """
    harness = await _Harness(
        _plan(["Researcher", "Writer"], [("Draft", "Writer"), ("Gather", "Researcher")])
    ).run("research then write")

    assert sorted(harness.task_events("task_detail")) == [("Draft", 0), ("Gather", 1)]


@pytest.mark.asyncio
async def test_a_failed_agent_does_not_shift_later_task_indices():
    """Researcher fails, so Gather (plan 0) is skipped; Draft must still be index 1."""
    harness = await _Harness(
        _plan(
            ["Researcher", "Writer"], [("Gather", "Researcher"), ("Draft", "Writer")]
        ),
        failing_agents={"Researcher"},
    ).run("research then write")

    assert harness.task_events("task_detail") == [("Draft", 1)]


@pytest.mark.asyncio
async def test_a_failed_task_reports_its_plan_index():
    harness = await _Harness(
        _plan(
            ["Researcher", "Writer"], [("Gather", "Researcher"), ("Draft", "Writer")]
        ),
        failing_tasks={"Draft"},
    ).run("research then write")

    assert harness.task_events("entity_error") == [("Draft", 1)]
    assert harness.task_events("task_detail") == [("Gather", 0)]


@pytest.mark.asyncio
async def test_synthesized_fallback_tasks_carry_their_plan_positions():
    """No task survives generation, so every planned task is synthesized.

    Researcher fails (Gather is skipped) and Draft fails, so the fallback runs.
    The synthesized tasks must still report plan positions 0 and 1.
    """
    harness = await _Harness(
        _plan(
            ["Researcher", "Writer"], [("Gather", "Researcher"), ("Draft", "Writer")]
        ),
        failing_agents={"Researcher"},
        failing_tasks={"Draft"},
    ).run("write and send")

    assert harness.task_events("task_detail") == [("Gather", 0), ("Draft", 1)]
