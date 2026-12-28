"""create_crew_progressive: assigning tasks to agents and tools."""

from unittest.mock import AsyncMock, Mock, patch

import pytest

from .support import ProgressiveGenerationCase, make_plan


class TestProgressiveTaskAssignment(ProgressiveGenerationCase):
    """Assigning tasks to agents and tools, including unassigned tasks and Genie detection."""

    @pytest.mark.asyncio
    async def test_create_crew_progressive_genie_tool_detection(self):
        """Broadcasts tool_config_needed when GenieTool found in task tools."""
        genie_tool_id = "genie-tool-id"
        tool_details = [
            {
                "title": "GenieTool",
                "name": "GenieTool",
                "description": "Genie",
                "id": genie_tool_id,
            },
        ]

        plan = make_plan(
            agents=[{"name": "Analyst", "role": "Data Analyst"}],
            tasks=[{"name": "Query Data", "assigned_agent": "Analyst"}],
        )

        agent_saved = {"id": "aid-1", "name": "Analyst", "role": "Data Analyst"}

        task_response = Mock()
        task_response.name = "Query Data"
        task_response.description = "Query the database"
        task_response.expected_output = "Data results"
        task_response.tools = [{"name": "GenieTool"}]
        task_response.llm_guardrail = None

        task_saved = {
            "id": "tid-1",
            "name": "Query Data",
            "description": "Query the database",
        }

        request = self._make_progressive_request(tools=["genie-tool-id"])
        gen_id = "gen-genie"

        with self._progressive_patches(
            plan=plan,
            agent_saved=agent_saved,
            task_saved=task_saved,
            task_gen_response=task_response,
            tool_details=tool_details,
        ) as m:
            # We need _create_tool_name_to_id_map to return correct mapping
            with patch.object(
                self.service,
                "_create_tool_name_to_id_map",
                return_value={"GenieTool": genie_tool_id},
            ):
                # Also mock _suggest_genie_space
                with patch.object(
                    self.service,
                    "_suggest_genie_space",
                    new_callable=AsyncMock,
                    return_value={"id": "space-1", "name": "Sales"},
                ):
                    await self.service.create_crew_progressive(request, None, gen_id)

            calls = m["sse"].broadcast_to_job.call_args_list
            event_types = [c.args[1].data["type"] for c in calls]
            assert "tool_config_needed" in event_types

            config_event = next(
                c for c in calls if c.args[1].data["type"] == "tool_config_needed"
            )
            assert config_event.args[1].data["tool_name"] == "GenieTool"
            assert config_event.args[1].data["task_id"] == "tid-1"
            assert config_event.args[1].data["suggested_space"]["id"] == "space-1"

    @pytest.mark.asyncio
    async def test_create_crew_progressive_unassigned_tasks_handled(self):
        """Tasks without assigned_agent are processed after all agents."""
        plan = make_plan(
            agents=[{"name": "Agent1", "role": "R1"}],
            tasks=[
                {"name": "Assigned Task", "assigned_agent": "Agent1"},
                {"name": "Unassigned Task"},  # No assigned_agent
            ],
        )
        agent_saved = {"id": "aid-1", "name": "Agent1", "role": "R1"}

        task_saves = [
            {"id": "tid-1", "name": "Assigned Task", "description": "d1"},
            {"id": "tid-2", "name": "Unassigned Task", "description": "d2"},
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

        request = self._make_progressive_request(prompt="build a crew, use 2 tasks")
        gen_id = "gen-unassigned"

        with self._progressive_patches(plan=plan, agent_saved=agent_saved) as m:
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

            calls = m["sse"].broadcast_to_job.call_args_list
            task_detail_events = [
                c for c in calls if c.args[1].data["type"] == "task_detail"
            ]
            assert len(task_detail_events) == 2

            complete_events = [
                c for c in calls if c.args[1].data["type"] == "generation_complete"
            ]
            assert len(complete_events) == 1
            assert len(complete_events[0].args[1].data["tasks"]) == 2

    @pytest.mark.asyncio
    async def test_create_crew_progressive_task_empty_assigned_agent(self):
        """Task with empty string assigned_agent goes to unassigned list.

        When the first agent has name="" and a task references a non-existent agent,
        the orphan reassignment sets assigned_agent="" which is falsy -> unassigned.
        """
        # First agent has empty name. The orphan reassignment code at line 965-966
        # assigns tasks with missing/invalid assigned_agent to plan_agents[0].get("name","") = ""
        # Then in the task grouping loop, assigned="" is falsy -> unassigned_tasks
        plan = make_plan(
            agents=[
                {"name": "", "role": "Worker"},
                {"name": "Agent2", "role": "R2"},
            ],
            tasks=[
                {"name": "Task1", "assigned_agent": "Agent2"},
                {
                    "name": "Task2",
                    "assigned_agent": "NonExistent",
                },  # Will be reassigned to ""
            ],
        )
        agent_saves = [
            {"id": "aid-1", "name": "", "role": "Worker"},
            {"id": "aid-2", "name": "Agent2", "role": "R2"},
        ]
        task_saves = [
            {"id": "tid-1", "name": "Task1", "description": "d1"},
            {"id": "tid-2", "name": "Task2", "description": "d2"},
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

        agent_configs = [
            {
                "name": "",
                "role": "Worker",
                "goal": "G1",
                "backstory": "B1",
                "advanced_config": {},
            },
            {
                "name": "Agent2",
                "role": "R2",
                "goal": "G2",
                "backstory": "B2",
                "advanced_config": {},
            },
        ]

        request = self._make_progressive_request(
            prompt="find and analyze data with 2 agents"
        )
        request.original_prompt = None
        gen_id = "gen-empty-assigned"

        with self._progressive_patches(plan=plan) as m:
            agent_call_idx = [0]
            task_call_idx = [0]

            async def agent_gen_se(**kwargs):
                idx = agent_call_idx[0]
                agent_call_idx[0] += 1
                return agent_configs[min(idx, len(agent_configs) - 1)]

            async def agent_save_se(data, gc):
                idx = min(agent_call_idx[0] - 1, len(agent_saves) - 1)
                return agent_saves[idx]

            async def task_gen_se(req, gc=None):
                idx = task_call_idx[0]
                task_call_idx[0] += 1
                return task_responses[min(idx, len(task_responses) - 1)]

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
            assert "generation_complete" in event_types

    @pytest.mark.asyncio
    async def test_create_crew_progressive_advanced_config_applied(self):
        """Agent advanced_config keys are copied to agent_data."""
        agent_gen_return = {
            "name": "Agent1",
            "role": "Specialist",
            "goal": "Do work",
            "backstory": "Expert",
            "advanced_config": {
                "max_iter": 5,
                "verbose": True,
                "allow_delegation": False,
            },
        }

        request = self._make_progressive_request()
        gen_id = "gen-adv-config"

        with self._progressive_patches(agent_gen_return=agent_gen_return) as m:
            await self.service.create_crew_progressive(request, None, gen_id)

            # Verify create_single_agent was called with advanced config keys
            call_args = m["repo"].create_single_agent.call_args
            agent_data = call_args[0][0]
            assert agent_data["max_iter"] == 5
            assert agent_data["verbose"] is True
            assert agent_data["allow_delegation"] is False

    @pytest.mark.asyncio
    async def test_create_crew_progressive_unassigned_tasks_genie_tool(self):
        """Unassigned tasks with GenieTool trigger tool_config_needed.

        Uses an agent with name="" so that orphan-reassigned tasks get
        assigned_agent="" (falsy) and end up in unassigned_tasks.
        """
        genie_tool_id = "genie-id"
        tool_details = [
            {
                "title": "GenieTool",
                "name": "GenieTool",
                "description": "Genie",
                "id": genie_tool_id,
            },
        ]

        plan = make_plan(
            agents=[
                {"name": "", "role": "Worker"},
                {"name": "Agent2", "role": "R2"},
            ],
            tasks=[
                {"name": "Task1", "assigned_agent": "Agent2"},
                {"name": "Unassigned Genie Task", "assigned_agent": "NonExistent"},
            ],
        )

        agent_saves = [
            {"id": "aid-1", "name": "", "role": "Worker"},
            {"id": "aid-2", "name": "Agent2", "role": "R2"},
        ]

        task_response_genie = Mock()
        task_response_genie.name = "Unassigned Genie Task"
        task_response_genie.description = "Query with genie"
        task_response_genie.expected_output = "Data"
        task_response_genie.tools = [{"name": "GenieTool"}]
        task_response_genie.llm_guardrail = None

        task_response_normal = Mock()
        task_response_normal.name = "Task1"
        task_response_normal.description = "Normal task"
        task_response_normal.expected_output = "Result"
        task_response_normal.tools = []
        task_response_normal.llm_guardrail = None

        task_saves = [
            {"id": "tid-1", "name": "Task1", "description": "Normal task"},
            {
                "id": "tid-2",
                "name": "Unassigned Genie Task",
                "description": "Query with genie",
            },
        ]

        agent_configs = [
            {
                "name": "",
                "role": "Worker",
                "goal": "G",
                "backstory": "B",
                "advanced_config": {},
            },
            {
                "name": "Agent2",
                "role": "R2",
                "goal": "G2",
                "backstory": "B2",
                "advanced_config": {},
            },
        ]

        request = self._make_progressive_request(
            prompt="find and analyze data with 2 agents", tools=["genie-id"]
        )
        request.original_prompt = None
        gen_id = "gen-unassigned-genie"

        with self._progressive_patches(plan=plan, tool_details=tool_details) as m:
            agent_call_idx = [0]
            task_call_idx = [0]

            async def agent_gen_se(**kwargs):
                idx = agent_call_idx[0]
                agent_call_idx[0] += 1
                return agent_configs[min(idx, len(agent_configs) - 1)]

            async def agent_save_se(data, gc):
                idx = min(agent_call_idx[0] - 1, len(agent_saves) - 1)
                return agent_saves[idx]

            async def task_gen_se(req, gc=None):
                idx = task_call_idx[0]
                task_call_idx[0] += 1
                if idx == 0:
                    return task_response_normal
                return task_response_genie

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

            with patch.object(
                self.service,
                "_create_tool_name_to_id_map",
                return_value={"GenieTool": genie_tool_id},
            ):
                with patch.object(
                    self.service,
                    "_suggest_genie_space",
                    new_callable=AsyncMock,
                    return_value={"id": "space-1", "name": "Sales"},
                ):
                    await self.service.create_crew_progressive(request, None, gen_id)

            calls = m["sse"].broadcast_to_job.call_args_list
            event_types = [c.args[1].data["type"] for c in calls]
            assert "tool_config_needed" in event_types

    @pytest.mark.asyncio
    async def test_create_crew_progressive_unassigned_task_error(self):
        """Error in unassigned task processing broadcasts entity_error.

        Uses agent with name="" to force tasks into unassigned_tasks list.
        """
        plan = make_plan(
            agents=[
                {"name": "", "role": "Worker"},
                {"name": "Agent2", "role": "R2"},
            ],
            tasks=[
                {"name": "Assigned Task", "assigned_agent": "Agent2"},
                {"name": "Failing Task", "assigned_agent": "NonExistent"},
            ],
        )

        agent_saves = [
            {"id": "aid-1", "name": "", "role": "Worker"},
            {"id": "aid-2", "name": "Agent2", "role": "R2"},
        ]

        task_response_ok = Mock()
        task_response_ok.name = "Assigned Task"
        task_response_ok.description = "OK task"
        task_response_ok.expected_output = "output"
        task_response_ok.tools = []
        task_response_ok.llm_guardrail = None

        task_saved_ok = {
            "id": "tid-1",
            "name": "Assigned Task",
            "description": "OK task",
        }

        agent_configs = [
            {
                "name": "",
                "role": "Worker",
                "goal": "G",
                "backstory": "B",
                "advanced_config": {},
            },
            {
                "name": "Agent2",
                "role": "R2",
                "goal": "G2",
                "backstory": "B2",
                "advanced_config": {},
            },
        ]

        request = self._make_progressive_request(
            prompt="find and analyze data with 2 agents"
        )
        request.original_prompt = None
        gen_id = "gen-unassigned-err"

        with self._progressive_patches(
            plan=plan,
            task_gen_response=task_response_ok,
            task_saved=task_saved_ok,
        ) as m:
            agent_call_idx = [0]
            call_count = [0]

            async def agent_gen_se(**kwargs):
                idx = agent_call_idx[0]
                agent_call_idx[0] += 1
                return agent_configs[min(idx, len(agent_configs) - 1)]

            async def agent_save_se(data, gc):
                idx = min(agent_call_idx[0] - 1, len(agent_saves) - 1)
                return agent_saves[idx]

            async def task_gen_se(req, gc=None):
                call_count[0] += 1
                if call_count[0] == 1:
                    return task_response_ok
                raise RuntimeError("unassigned task generation failed")

            m["agent_gen"].generate_agent = AsyncMock(side_effect=agent_gen_se)
            m["repo"].create_single_agent = AsyncMock(side_effect=agent_save_se)
            m["task_gen"].generate_task = AsyncMock(side_effect=task_gen_se)

            await self.service.create_crew_progressive(request, None, gen_id)

            calls = m["sse"].broadcast_to_job.call_args_list
            event_types = [c.args[1].data["type"] for c in calls]
            assert "entity_error" in event_types
            assert "generation_complete" in event_types

            error_events = [
                c for c in calls if c.args[1].data.get("type") == "entity_error"
            ]
            unassigned_errors = [
                e for e in error_events if e.args[1].data.get("entity_type") == "task"
            ]
            assert len(unassigned_errors) >= 1
