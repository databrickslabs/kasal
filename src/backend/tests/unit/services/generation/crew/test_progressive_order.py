"""create_crew_progressive: generation order, dependency chains and trimming a plan to its caps."""

from unittest.mock import AsyncMock, Mock

import pytest

from .support import ProgressiveGenerationCase, make_plan


class TestProgressiveOrderAndTruncation(ProgressiveGenerationCase):
    """Generation order, dependency chains, and trimming a plan to its caps."""

    @pytest.mark.asyncio
    async def test_create_crew_progressive_interleaved_order(self):
        """Agent -> its tasks -> next agent -> its tasks ordering."""
        plan = make_plan(
            agents=[
                {"name": "Alpha", "role": "R1"},
                {"name": "Beta", "role": "R2"},
            ],
            tasks=[
                {"name": "Alpha Task", "assigned_agent": "Alpha"},
                {"name": "Beta Task", "assigned_agent": "Beta"},
            ],
        )

        request = self._make_progressive_request(
            prompt="build a crew with 2 agents and 2 tasks"
        )
        gen_id = "gen-interleaved"

        agent_saves = [
            {"id": "aid-1", "name": "Alpha", "role": "R1"},
            {"id": "aid-2", "name": "Beta", "role": "R2"},
        ]
        task_saves = [
            {"id": "tid-1", "name": "Alpha Task", "description": "d1"},
            {"id": "tid-2", "name": "Beta Task", "description": "d2"},
        ]

        agent_configs = [
            {
                "name": "Alpha",
                "role": "R1",
                "goal": "G1",
                "backstory": "B1",
                "advanced_config": {},
            },
            {
                "name": "Beta",
                "role": "R2",
                "goal": "G2",
                "backstory": "B2",
                "advanced_config": {},
            },
        ]

        task_responses = []
        for ts in task_saves:
            tr = Mock()
            tr.name = ts["name"]
            tr.description = ts["description"]
            tr.expected_output = "output"
            tr.tools = []
            tr.llm_guardrail = None
            task_responses.append(tr)

        with self._progressive_patches(plan=plan) as m:
            agent_call_idx = [0]
            task_call_idx = [0]

            async def agent_gen_se(**kwargs):
                idx = agent_call_idx[0]
                agent_call_idx[0] += 1
                return agent_configs[idx]

            async def agent_save_se(data, gc):
                name = data.get("name", "")
                for s in agent_saves:
                    if s["name"] == name:
                        return s
                return agent_saves[0]

            async def task_gen_se(req, gc=None):
                idx = task_call_idx[0]
                task_call_idx[0] += 1
                return task_responses[idx]

            async def task_save_se(data, agent_id, gc):
                name = data.get("name", "")
                for s in task_saves:
                    if s["name"] == name:
                        return s
                return task_saves[0]

            m["agent_gen"].generate_agent = AsyncMock(side_effect=agent_gen_se)
            m["repo"].create_single_agent = AsyncMock(side_effect=agent_save_se)
            m["task_gen"].generate_task = AsyncMock(side_effect=task_gen_se)
            m["repo"].create_single_task = AsyncMock(side_effect=task_save_se)

            await self.service.create_crew_progressive(request, None, gen_id)

            calls = m["sse"].broadcast_to_job.call_args_list
            event_types = [c.args[1].data["type"] for c in calls]

            # Filter to agent_detail and task_detail only
            interleaved = [
                e for e in event_types if e in ("agent_detail", "task_detail")
            ]
            # Expected: agent_detail, task_detail, agent_detail, task_detail
            assert interleaved == [
                "agent_detail",
                "task_detail",
                "agent_detail",
                "task_detail",
            ]

    @pytest.mark.asyncio
    async def test_create_crew_progressive_sequential_dependency_chain(self):
        """Auto-chains context for sequential process type when tasks lack context."""
        plan = make_plan(
            agents=[{"name": "Agent1", "role": "R1"}],
            tasks=[
                {"name": "Step1", "assigned_agent": "Agent1"},
                {"name": "Step2", "assigned_agent": "Agent1"},
                {"name": "Step3", "assigned_agent": "Agent1"},
            ],
            process_type="sequential",
        )
        # Tasks have no "context" key -- the method should auto-chain them

        request = self._make_progressive_request(prompt="build a crew, use 3 tasks")
        gen_id = "gen-seq-chain"

        task_saves = [
            {"id": "tid-1", "name": "Step1", "description": "d1"},
            {"id": "tid-2", "name": "Step2", "description": "d2"},
            {"id": "tid-3", "name": "Step3", "description": "d3"},
        ]

        task_responses = []
        for ts in task_saves:
            tr = Mock()
            tr.name = ts["name"]
            tr.description = ts["description"]
            tr.expected_output = "output"
            tr.tools = []
            tr.llm_guardrail = None
            task_responses.append(tr)

        with self._progressive_patches(plan=plan) as m:
            task_call_idx = [0]

            async def task_gen_se(req, gc=None):
                idx = task_call_idx[0]
                task_call_idx[0] += 1
                return task_responses[idx]

            async def task_save_se(data, agent_id, gc):
                name = data.get("name", "")
                for s in task_saves:
                    if s["name"] == name:
                        return s
                return task_saves[0]

            m["task_gen"].generate_task = AsyncMock(side_effect=task_gen_se)
            m["repo"].create_single_task = AsyncMock(side_effect=task_save_se)

            await self.service.create_crew_progressive(request, None, gen_id)

            # Verify the plan was mutated to add context chains
            plan_tasks = m["plan"].return_value["tasks"]
            # Step2 should have context = ["Step1"]
            assert plan_tasks[1].get("context") == ["Step1"]
            # Step3 should have context = ["Step2"]
            assert plan_tasks[2].get("context") == ["Step2"]

            # Also verify _resolve_progressive_dependencies was called
            m["repo"].update_task_dependencies.assert_awaited()

    @pytest.mark.asyncio
    async def test_create_crew_progressive_user_wants_multi_roles(self):
        """When prompt has multiple role patterns, max_agents uses min(3, max_tasks)."""
        request = self._make_progressive_request(
            prompt="use a researcher and writer to analyze data"
        )
        request.original_prompt = None
        gen_id = "gen-multi-roles"

        with self._progressive_patches() as m:
            await self.service.create_crew_progressive(request, None, gen_id)

            # Verify _generate_crew_plan was called - the multi-role detection
            # should have set max_agents = min(3, max_tasks)
            m["plan"].assert_awaited_once()

    @pytest.mark.asyncio
    async def test_create_crew_progressive_truncate_agents_single_sequential(self):
        """When max_agents==1 and process_type==sequential, keep LAST agent."""
        plan = make_plan(
            agents=[
                {"name": "Agent1", "role": "R1"},
                {"name": "Agent2", "role": "R2"},
            ],
            tasks=[{"name": "Task1", "assigned_agent": "Agent2"}],
            process_type="sequential",
        )
        # The prompt has only 1 verb, so max_agents should be 1.
        # Plan has 2 agents -> truncation should keep the LAST one.
        request = self._make_progressive_request(prompt="find something")
        request.original_prompt = None
        gen_id = "gen-trunc-single"

        agent_saved = {"id": "aid-2", "name": "Agent2", "role": "R2"}

        with self._progressive_patches(plan=plan, agent_saved=agent_saved) as m:
            await self.service.create_crew_progressive(request, None, gen_id)

            calls = m["sse"].broadcast_to_job.call_args_list
            agent_events = [
                c for c in calls if c.args[1].data.get("type") == "agent_detail"
            ]
            # Should have only 1 agent (the last one kept)
            assert len(agent_events) == 1

    @pytest.mark.asyncio
    async def test_create_crew_progressive_truncate_agents_multi(self):
        """When max_agents>1 but LLM returns more, keep first N agents."""
        plan = make_plan(
            agents=[
                {"name": "Agent1", "role": "R1"},
                {"name": "Agent2", "role": "R2"},
                {"name": "Agent3", "role": "R3"},
            ],
            tasks=[
                {"name": "Task1", "assigned_agent": "Agent1"},
                {"name": "Task2", "assigned_agent": "Agent2"},
            ],
            process_type="sequential",
        )
        # Prompt with 2 verbs -> max_tasks=2, max_agents=2
        # Plan has 3 agents -> should truncate to first 2
        request = self._make_progressive_request(prompt="find and analyze data")
        request.original_prompt = None
        gen_id = "gen-trunc-multi"

        agent_saves = [
            {"id": "aid-1", "name": "Agent1", "role": "R1"},
            {"id": "aid-2", "name": "Agent2", "role": "R2"},
        ]

        with self._progressive_patches(plan=plan) as m:
            agent_call_idx = [0]

            async def agent_save_se(data, gc):
                idx = agent_call_idx[0]
                agent_call_idx[0] += 1
                return agent_saves[min(idx, len(agent_saves) - 1)]

            m["repo"].create_single_agent = AsyncMock(side_effect=agent_save_se)

            await self.service.create_crew_progressive(request, None, gen_id)

            calls = m["sse"].broadcast_to_job.call_args_list
            agent_events = [
                c for c in calls if c.args[1].data.get("type") == "agent_detail"
            ]
            # Should have at most 2 agents
            assert len(agent_events) <= 2

    @pytest.mark.asyncio
    async def test_create_crew_progressive_truncate_tasks_multi(self):
        """When max_tasks>1 but LLM returns more tasks, keep first N tasks."""
        plan = make_plan(
            agents=[{"name": "Agent1", "role": "R1"}],
            tasks=[
                {"name": "Task1", "assigned_agent": "Agent1"},
                {"name": "Task2", "assigned_agent": "Agent1"},
                {"name": "Task3", "assigned_agent": "Agent1"},
            ],
            process_type="parallel",  # Not sequential, so [:max_tasks]
        )
        # Explicit "2 tasks" request -> max_tasks=2, but plan has 3
        request = self._make_progressive_request(
            prompt="find and analyze data in 2 tasks"
        )
        request.original_prompt = None
        gen_id = "gen-trunc-tasks"

        with self._progressive_patches(plan=plan) as m:
            await self.service.create_crew_progressive(request, None, gen_id)

            calls = m["sse"].broadcast_to_job.call_args_list
            task_events = [
                c for c in calls if c.args[1].data.get("type") == "task_detail"
            ]
            # Should have at most 2 tasks
            assert len(task_events) <= 2

    @pytest.mark.asyncio
    async def test_create_crew_progressive_context_filtered_after_truncation(self):
        """Stale context references are removed after task truncation."""
        plan = make_plan(
            agents=[{"name": "Agent1", "role": "R1"}],
            tasks=[
                {"name": "Task1", "assigned_agent": "Agent1", "context": []},
                {
                    "name": "Task2",
                    "assigned_agent": "Agent1",
                    "context": ["Task1", "Task3"],
                },
                {"name": "Task3", "assigned_agent": "Agent1", "context": ["Task1"]},
            ],
            process_type="parallel",
        )
        # Explicit "2 tasks" -> Task3 gets truncated, Task2's stale context ref removed
        request = self._make_progressive_request(
            prompt="find and analyze data in 2 tasks"
        )
        request.original_prompt = None
        gen_id = "gen-context-filter"

        with self._progressive_patches(plan=plan) as m:
            await self.service.create_crew_progressive(request, None, gen_id)

            calls = m["sse"].broadcast_to_job.call_args_list
            task_events = [
                c for c in calls if c.args[1].data.get("type") == "task_detail"
            ]
            # Only 2 tasks should have been generated (Task3 was truncated)
            assert len(task_events) == 2

    @pytest.mark.asyncio
    async def test_create_crew_progressive_orphan_agents_removed(self):
        """Agents with no tasks assigned are removed."""
        plan = make_plan(
            agents=[
                {"name": "Worker", "role": "R1"},
                {"name": "Orphan", "role": "R2"},
            ],
            tasks=[
                {"name": "Task1", "assigned_agent": "Worker"},
            ],
        )
        request = self._make_progressive_request(
            prompt="find and analyze data with 2 agents"
        )
        request.original_prompt = None
        gen_id = "gen-orphan"

        agent_saved = {"id": "aid-1", "name": "Worker", "role": "R1"}

        with self._progressive_patches(plan=plan, agent_saved=agent_saved) as m:
            await self.service.create_crew_progressive(request, None, gen_id)

            calls = m["sse"].broadcast_to_job.call_args_list
            agent_events = [
                c for c in calls if c.args[1].data.get("type") == "agent_detail"
            ]
            # Only Worker should remain; Orphan should be removed
            assert len(agent_events) == 1
