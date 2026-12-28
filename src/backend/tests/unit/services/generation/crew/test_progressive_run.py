"""create_crew_progressive end to end: persistence, auto-execution, broadcasts and failures."""

import os
from unittest.mock import AsyncMock, MagicMock, Mock, patch

import pytest

from .support import ProgressiveGenerationCase, make_plan


class TestProgressiveRunAndPersist(ProgressiveGenerationCase):
    """create_crew_progressive end to end: persistence, auto-execution, broadcasts, tracing."""

    @pytest.mark.asyncio
    async def test_chat_answer_mode_short_circuits_to_fast_path(self):
        """chat_mode_type='chat' + auto_execute=True IS the chat answer run: it
        takes _run_chat_fast_path (single light agent) and never plans a crew."""
        request = self._make_progressive_request(
            auto_execute=True,
            chat_mode_type="chat",
            session_id="chat-1",
        )

        with self._progressive_patches() as m:
            with patch.object(
                self.service, "_run_chat_fast_path", new_callable=AsyncMock
            ) as fast_path:
                await self.service.create_crew_progressive(request, None, "gen-fast")

            fast_path.assert_awaited_once()
            m["plan"].assert_not_called()

    @pytest.mark.asyncio
    async def test_generated_tasks_persist_only_their_assigned_mcp_servers(self):
        request = self._make_progressive_request()
        request.mcp_servers = ["postgres", "studio"]
        outline = make_plan(
            tasks=[
                {"name": "Fetch data", "assigned_agent": "Agent1"},
                {"name": "Create slides", "assigned_agent": "Agent1"},
            ]
        )
        with (
            self._progressive_patches(plan=outline) as m,
            patch(
                "src.services.generation.crew.progressive.describe_selected_mcps",
                new_callable=AsyncMock,
                return_value=[{"name": "postgres"}, {"name": "studio"}],
            ),
            patch(
                "src.services.generation.crew.progressive.assign_mcps_to_tasks",
                new_callable=AsyncMock,
                return_value={"0": ["postgres"], "1": ["studio"]},
            ),
        ):
            await self.service.create_crew_progressive(request, None, "gen-mcp")
            saved = m["repo"].create_single_task.call_args_list
            assert len(saved) == 2
            configs = [call.args[0]["tool_configs"] for call in saved]
            assert configs == [
                {"MCP_SERVERS": {"servers": ["postgres"]}},
                {"MCP_SERVERS": {"servers": ["studio"]}},
            ]

    @pytest.mark.asyncio
    async def test_create_crew_progressive_happy_path(self):
        """Full flow broadcasts plan_ready, agent_detail, task_detail, generation_complete."""
        request = self._make_progressive_request()
        gen_id = "gen-happy"

        with self._progressive_patches() as m:
            await self.service.create_crew_progressive(request, None, gen_id)

            calls = m["sse"].broadcast_to_job.call_args_list
            event_types = [c.args[1].data["type"] for c in calls]

            assert "plan_ready" in event_types
            assert "agent_detail" in event_types
            assert "task_detail" in event_types
            assert "generation_complete" in event_types

            # plan_ready should come first
            assert event_types.index("plan_ready") < event_types.index("agent_detail")
            assert event_types.index("agent_detail") < event_types.index("task_detail")
            assert event_types.index("task_detail") < event_types.index(
                "generation_complete"
            )

    @pytest.mark.asyncio
    async def test_create_crew_progressive_persists_via_isolated_session(self):
        """Regression: on SQLite the generation flow must run on a PRIVATE
        connection (get_isolated_db_session), never the shared StaticPool
        async_session_factory. Sharing the one connection let a concurrent
        request's commit/rollback discard a committed agent mid-generation,
        breaking the next task's agent_id foreign key."""
        request = self._make_progressive_request()

        with self._progressive_patches() as m:
            # The shared StaticPool factory must NOT back the generation session.
            with patch("src.db.session.async_session_factory") as shared_factory:
                await self.service.create_crew_progressive(request, None, "gen-iso")
                shared_factory.assert_not_called()

            # The isolated (private-connection) session WAS used.
            m["session_factory"].assert_called()

    @pytest.mark.asyncio
    async def test_create_crew_progressive_auto_executes_when_requested(self):
        """ChatMode (auto_execute=True): the backend runs the crew itself and folds
        the new execution id INTO generation_complete (one terminal event) so the
        run survives a session switch before the plan finishes."""
        request = self._make_progressive_request(
            auto_execute=True,
            session_id="chat-1",
            mcp_servers=["Databricks Genie: Sales"],
        )
        gen_id = "gen-auto"

        with self._progressive_patches() as m:
            with patch(
                "src.services.execution.service.ExecutionService"
            ) as mock_exec_cls:
                mock_exec = Mock()
                mock_exec.create_execution = AsyncMock(
                    return_value={
                        "execution_id": "job-auto-1",
                        "status": "running",
                        "run_name": "Auto Run",
                    }
                )
                mock_exec_cls.return_value = mock_exec

                await self.service.create_crew_progressive(request, None, gen_id)

            calls = m["sse"].broadcast_to_job.call_args_list
            event_types = [c.args[1].data["type"] for c in calls]
            assert "generation_complete" in event_types
            # No separate execution_started event — it's folded in.
            assert "execution_started" not in event_types

            complete = next(
                c for c in calls if c.args[1].data["type"] == "generation_complete"
            )
            assert complete.args[1].data["execution_id"] == "job-auto-1"
            assert complete.args[1].data["run_name"] == "Auto Run"

            # The crew was executed via a CrewConfig built from the generated
            # agents/tasks, carrying the chat's session + memory scope.
            cfg = mock_exec.create_execution.call_args.kwargs["config"]
            assert cfg.session_id == "chat-1"
            assert any(k.startswith("agent_") for k in cfg.agents_yaml)
            # Not launched via FastAPI BackgroundTasks (none in this context).
            assert (
                mock_exec.create_execution.call_args.kwargs["background_tasks"] is None
            )

    @pytest.mark.asyncio
    async def test_create_crew_progressive_no_auto_execute_for_agentbuilder(self):
        """AgentBuilder (auto_execute=False, the default): the plan is generated
        and rendered, but the backend never starts a run."""
        request = self._make_progressive_request(auto_execute=False)
        gen_id = "gen-no-auto"

        with self._progressive_patches() as m:
            with patch(
                "src.services.execution.service.ExecutionService"
            ) as mock_exec_cls:
                await self.service.create_crew_progressive(request, None, gen_id)
                mock_exec_cls.assert_not_called()

            complete = next(
                c
                for c in m["sse"].broadcast_to_job.call_args_list
                if c.args[1].data["type"] == "generation_complete"
            )
            assert "execution_id" not in complete.args[1].data

    @pytest.mark.asyncio
    async def test_create_crew_progressive_auto_execute_failure_is_isolated(self):
        """A failure starting the backend run is reported via execution_error on
        generation_complete (not generation_failed) — generation itself succeeded."""
        request = self._make_progressive_request(auto_execute=True, session_id="chat-2")
        gen_id = "gen-auto-fail"

        with self._progressive_patches() as m:
            with patch(
                "src.services.execution.service.ExecutionService"
            ) as mock_exec_cls:
                mock_exec = Mock()
                mock_exec.create_execution = AsyncMock(
                    side_effect=RuntimeError("no capacity")
                )
                mock_exec_cls.return_value = mock_exec

                await self.service.create_crew_progressive(request, None, gen_id)

            calls = m["sse"].broadcast_to_job.call_args_list
            event_types = [c.args[1].data["type"] for c in calls]
            assert "generation_complete" in event_types
            assert "generation_failed" not in event_types
            complete = next(
                c for c in calls if c.args[1].data["type"] == "generation_complete"
            )
            assert "execution_id" not in complete.args[1].data
            assert "no capacity" in complete.args[1].data["execution_error"]

    @pytest.mark.asyncio
    async def test_create_crew_progressive_skips_auto_execute_when_no_tasks(self):
        """Regression: if task generation AND the fallback both yield nothing, the
        backend must NOT launch a taskless crew (which crashes in crew preparation).
        It reports a clear, actionable execution_error instead."""
        plan = make_plan(
            agents=[{"name": "Agent1", "role": "R1"}],
            tasks=[{"name": "Task1", "assigned_agent": "Agent1"}],
        )
        agent_saved = {"id": "agent-id-1", "name": "Agent1", "role": "R1"}

        request = self._make_progressive_request(auto_execute=True, session_id="chat-x")
        gen_id = "gen-no-tasks-autoexec"

        with self._progressive_patches(plan=plan, agent_saved=agent_saved) as m:
            # Normal task generation fails for every task...
            m["task_gen"].generate_task = AsyncMock(
                side_effect=RuntimeError("task generation failed")
            )
            # ...and the fallback's persistence also fails, leaving zero tasks.
            m["repo"].create_single_task = AsyncMock(
                side_effect=RuntimeError("db write failed")
            )

            with patch(
                "src.services.execution.service.ExecutionService"
            ) as mock_exec_cls:
                await self.service.create_crew_progressive(request, None, gen_id)
                # A taskless crew must never be launched.
                mock_exec_cls.assert_not_called()

            calls = m["sse"].broadcast_to_job.call_args_list
            complete = next(
                c for c in calls if c.args[1].data["type"] == "generation_complete"
            )
            assert "execution_id" not in complete.args[1].data
            assert "runnable tasks" in complete.args[1].data["execution_error"]

    @pytest.mark.asyncio
    async def test_create_crew_progressive_broadcasts_generation_complete(self):
        """Final event has agents and tasks lists."""
        plan = make_plan(
            agents=[{"name": "Agent1", "role": "R1"}],
            tasks=[{"name": "Task1", "assigned_agent": "Agent1"}],
        )
        agent_saved = {"id": "aid-1", "name": "Agent1", "role": "R1"}
        task_saved = {"id": "tid-1", "name": "Task1", "description": "d1"}

        request = self._make_progressive_request()
        gen_id = "gen-complete"

        with self._progressive_patches(
            plan=plan, agent_saved=agent_saved, task_saved=task_saved
        ) as m:
            await self.service.create_crew_progressive(request, None, gen_id)

            calls = m["sse"].broadcast_to_job.call_args_list
            complete_events = [
                c for c in calls if c.args[1].data["type"] == "generation_complete"
            ]
            assert len(complete_events) == 1

            complete_data = complete_events[0].args[1].data
            assert complete_data["status"] == "completed"
            assert isinstance(complete_data["agents"], list)
            assert isinstance(complete_data["tasks"], list)
            assert len(complete_data["agents"]) == 1
            assert len(complete_data["tasks"]) == 1
            assert complete_data["agents"][0]["name"] == "Agent1"

    @pytest.mark.asyncio
    async def test_create_crew_progressive_uses_env_model_fallback(self):
        """When request.model is None, the engine default is used (the old
        CREW_MODEL env override is ignored)."""
        from src.services.generation.crew import progressive

        request = self._make_progressive_request(model=None)
        gen_id = "gen-model-fallback"

        with self._progressive_patches() as m:
            with patch.dict(os.environ, {"CREW_MODEL": "env-model"}, clear=False):
                await self.service.create_crew_progressive(request, None, gen_id)

            call_args = m["plan"].call_args
            assert call_args.args[2] == progressive.DEFAULT_ENGINE_MODEL

    @pytest.mark.asyncio
    async def test_create_crew_progressive_mlflow_enabled_success(self):
        """When mlflow_enabled=True, start_root_trace is called as context manager."""
        request = self._make_progressive_request()
        gen_id = "gen-mlflow-ok"

        with self._progressive_patches() as m:
            mock_trace_ctx = MagicMock()
            mock_trace_ctx.__enter__ = Mock(return_value=None)
            mock_trace_ctx.__exit__ = Mock(return_value=False)

            with patch(
                "src.services.mlflow.tracing.start_root_trace",
                Mock(return_value=mock_trace_ctx),
            ):
                await self.service.create_crew_progressive(
                    request, None, gen_id, mlflow_enabled=True
                )

            calls = m["sse"].broadcast_to_job.call_args_list
            event_types = [c.args[1].data["type"] for c in calls]
            assert "generation_complete" in event_types

    @pytest.mark.asyncio
    async def test_create_crew_progressive_mlflow_enabled_import_error(self):
        """When mlflow tracing import fails, falls back to nullcontext."""
        request = self._make_progressive_request()
        gen_id = "gen-mlflow-err"

        with self._progressive_patches() as m:
            # Make start_root_trace raise an exception
            with patch(
                "src.services.mlflow.tracing.start_root_trace",
                Mock(side_effect=ImportError("no mlflow")),
            ):
                await self.service.create_crew_progressive(
                    request, None, gen_id, mlflow_enabled=True
                )

            calls = m["sse"].broadcast_to_job.call_args_list
            event_types = [c.args[1].data["type"] for c in calls]
            assert "generation_complete" in event_types

    @pytest.mark.asyncio
    async def test_create_crew_progressive_lakebase_enabled(self):
        """When lakebase is enabled, uses lakebase session factory."""
        request = self._make_progressive_request()
        gen_id = "gen-lakebase"

        plan = make_plan()

        with self._progressive_patches(plan=plan) as m:
            # Override is_lakebase_enabled to return True
            with patch(
                "src.db.database_router.is_lakebase_enabled",
                new_callable=AsyncMock,
                return_value=True,
            ):
                with patch(
                    "src.db.database_router.get_lakebase_config_from_db",
                    new_callable=AsyncMock,
                    return_value={"instance_name": "test-lakebase"},
                ):
                    mock_lb_session = AsyncMock()
                    mock_lb_session.__aenter__ = AsyncMock(
                        return_value=AsyncMock(commit=AsyncMock(), rollback=AsyncMock())
                    )
                    mock_lb_session.__aexit__ = AsyncMock(return_value=False)

                    with patch(
                        "src.db.lakebase_session.get_lakebase_session",
                        return_value=mock_lb_session,
                    ):
                        await self.service.create_crew_progressive(
                            request, None, gen_id
                        )

            calls = m["sse"].broadcast_to_job.call_args_list
            event_types = [c.args[1].data["type"] for c in calls]
            assert "generation_complete" in event_types

    @pytest.mark.asyncio
    async def test_create_crew_progressive_lakebase_no_config(self, monkeypatch):
        """When lakebase config is None, the Apps binding names the instance."""
        request = self._make_progressive_request()
        gen_id = "gen-lakebase-noconf"
        monkeypatch.setenv("KASAL_LAKEBASE_RESOURCE", "bound-instance")

        with self._progressive_patches():
            with patch(
                "src.db.database_router.is_lakebase_enabled",
                new_callable=AsyncMock,
                return_value=True,
            ):
                with patch(
                    "src.db.database_router.get_lakebase_config_from_db",
                    new_callable=AsyncMock,
                    return_value=None,
                ):
                    mock_lb_session = AsyncMock()
                    mock_lb_session.__aenter__ = AsyncMock(
                        return_value=AsyncMock(commit=AsyncMock(), rollback=AsyncMock())
                    )
                    mock_lb_session.__aexit__ = AsyncMock(return_value=False)

                    with patch(
                        "src.db.lakebase_session.get_lakebase_session",
                        return_value=mock_lb_session,
                    ) as mock_get_lb:
                        await self.service.create_crew_progressive(
                            request, None, gen_id
                        )
                        # Falls back to the Apps binding (never an invented name).
                        # Asserted on the ARGUMENT, not the call count: the
                        # generation opens more than one private-connection
                        # session (the recipe lookup takes a short-lived one of
                        # its own before planning), and every one of them must
                        # resolve the same instance name. A count assertion here
                        # would fail for a reason that has nothing to do with
                        # the env-var fallback this test exists to check.
                        mock_get_lb.assert_called_with("bound-instance")
                        assert mock_get_lb.call_count >= 1


class TestProgressiveFailures(ProgressiveGenerationCase):
    """create_crew_progressive when planning, an agent, a task or tool resolution fails."""

    @pytest.mark.asyncio
    async def test_create_crew_progressive_planning_failure(self):
        """Broadcasts generation_failed when planning raises an exception."""
        request = self._make_progressive_request()
        gen_id = "gen-plan-fail"

        with self._progressive_patches() as m:
            m["plan"].side_effect = RuntimeError("LLM timeout")

            await self.service.create_crew_progressive(request, None, gen_id)

            calls = m["sse"].broadcast_to_job.call_args_list
            event_types = [c.args[1].data["type"] for c in calls]
            assert "generation_failed" in event_types
            fail_event = next(
                c for c in calls if c.args[1].data["type"] == "generation_failed"
            )
            assert "LLM timeout" in fail_event.args[1].data["error"]

    @pytest.mark.asyncio
    async def test_create_crew_progressive_empty_plan(self):
        """An empty plan degrades to a single responder, never generation_failed."""
        request = self._make_progressive_request()
        gen_id = "gen-empty"

        empty_plan = {
            "agents": [],
            "tasks": [{"name": "T1"}],
            "process_type": "sequential",
        }

        with self._progressive_patches(plan=empty_plan) as m:
            await self.service.create_crew_progressive(request, None, gen_id)

            # An empty plan is "nothing to build" — the run DEGRADES to a
            # single responder (the chat fast-path shape) instead of failing
            # the whole generation over a conversational message.
            calls = m["sse"].broadcast_to_job.call_args_list
            event_types = [c.args[1].data["type"] for c in calls]
            assert "generation_failed" not in event_types

    @pytest.mark.asyncio
    async def test_create_crew_progressive_agent_error_continues(self):
        """Agent error broadcasts entity_error and continues to next agent."""
        plan = make_plan(
            agents=[
                {"name": "Agent1", "role": "R1"},
                {"name": "Agent2", "role": "R2"},
            ],
            tasks=[
                {"name": "Task1", "assigned_agent": "Agent1"},
                {"name": "Task2", "assigned_agent": "Agent2"},
            ],
        )
        agent_saved_2 = {"id": "agent-id-2", "name": "Agent2", "role": "R2"}
        task_saved = {"id": "task-id-1", "name": "Task2", "description": "desc"}

        request = self._make_progressive_request(
            prompt="build a crew with 2 agents and 2 tasks"
        )
        gen_id = "gen-agent-err"

        with self._progressive_patches(
            plan=plan, agent_saved=agent_saved_2, task_saved=task_saved
        ) as m:
            # First agent generation fails, second succeeds
            call_count = [0]

            async def agent_gen_side_effect(**kwargs):
                call_count[0] += 1
                if call_count[0] == 1:
                    raise RuntimeError("agent generation failed")
                return {
                    "name": "Agent2",
                    "role": "R2",
                    "goal": "G2",
                    "backstory": "B2",
                    "advanced_config": {},
                }

            m["agent_gen"].generate_agent = AsyncMock(side_effect=agent_gen_side_effect)

            await self.service.create_crew_progressive(request, None, gen_id)

            calls = m["sse"].broadcast_to_job.call_args_list
            event_types = [c.args[1].data["type"] for c in calls]
            assert "entity_error" in event_types
            assert "agent_detail" in event_types
            assert "generation_complete" in event_types

            # Verify entity_error is for agent
            error_event = next(
                c for c in calls if c.args[1].data["type"] == "entity_error"
            )
            assert error_event.args[1].data["entity_type"] == "agent"
            assert error_event.args[1].data["name"] == "Agent1"

    @pytest.mark.asyncio
    async def test_create_crew_progressive_task_error_continues(self):
        """Task error broadcasts entity_error and continues to next task."""
        plan = make_plan(
            agents=[{"name": "Agent1", "role": "R1"}],
            tasks=[
                {"name": "Task1", "assigned_agent": "Agent1"},
                {"name": "Task2", "assigned_agent": "Agent1"},
            ],
        )
        agent_saved = {"id": "agent-id-1", "name": "Agent1", "role": "R1"}

        request = self._make_progressive_request()
        gen_id = "gen-task-err"

        task_response_ok = Mock()
        task_response_ok.name = "Task2"
        task_response_ok.description = "desc2"
        task_response_ok.expected_output = "output2"
        task_response_ok.tools = []
        task_response_ok.llm_guardrail = None

        task_saved_ok = {"id": "task-id-2", "name": "Task2", "description": "desc2"}

        with self._progressive_patches(
            plan=plan,
            agent_saved=agent_saved,
            task_saved=task_saved_ok,
            task_gen_response=task_response_ok,
        ) as m:
            # First task generation fails, second succeeds
            call_count = [0]

            async def task_gen_side_effect(req, gc=None):
                call_count[0] += 1
                if call_count[0] == 1:
                    raise RuntimeError("task generation failed")
                return task_response_ok

            m["task_gen"].generate_task = AsyncMock(side_effect=task_gen_side_effect)

            await self.service.create_crew_progressive(request, None, gen_id)

            calls = m["sse"].broadcast_to_job.call_args_list
            event_types = [c.args[1].data["type"] for c in calls]
            assert "entity_error" in event_types
            assert "generation_complete" in event_types

            error_event = next(
                c for c in calls if c.args[1].data["type"] == "entity_error"
            )
            assert error_event.args[1].data["entity_type"] == "task"

    @pytest.mark.asyncio
    async def test_create_crew_progressive_synthesizes_tasks_when_all_task_gen_fails(
        self,
    ):
        """Regression: when EVERY per-task LLM generation fails (common with small
        models that occasionally return malformed JSON), the crew would otherwise
        reach auto-execute with agents but ZERO tasks and die in crew preparation
        ('Failed to prepare crew'). The fallback must synthesize minimal tasks from
        the plan so the crew stays runnable."""
        plan = make_plan(
            agents=[{"name": "Agent1", "role": "R1"}],
            tasks=[{"name": "Task1", "assigned_agent": "Agent1"}],
        )
        agent_saved = {"id": "agent-id-1", "name": "Agent1", "role": "R1"}
        # The fallback persists the synthesized task via create_single_task.
        task_saved = {"id": "task-fallback-1", "name": "Task1", "description": "synth"}

        request = self._make_progressive_request()
        gen_id = "gen-task-synth"

        with self._progressive_patches(
            plan=plan,
            agent_saved=agent_saved,
            task_saved=task_saved,
        ) as m:
            # EVERY task generation fails — the normal path produces no tasks.
            m["task_gen"].generate_task = AsyncMock(
                side_effect=RuntimeError("task generation failed")
            )

            await self.service.create_crew_progressive(request, None, gen_id)

            calls = m["sse"].broadcast_to_job.call_args_list
            event_types = [c.args[1].data["type"] for c in calls]
            # The failed normal generation still reports an entity_error...
            assert "entity_error" in event_types
            # ...but the fallback synthesizes a task so the crew isn't empty.
            assert "task_detail" in event_types
            complete = next(
                c for c in calls if c.args[1].data["type"] == "generation_complete"
            )
            assert len(complete.args[1].data["tasks"]) >= 1
            # The fallback used create_single_task even though generate_task failed.
            m["repo"].create_single_task.assert_awaited()

    @pytest.mark.asyncio
    async def test_create_crew_progressive_unexpected_error_broadcasts_failed(self):
        """An unexpected error in the session block broadcasts generation_failed."""
        request = self._make_progressive_request()
        gen_id = "gen-unexpected"

        with self._progressive_patches() as m:
            # Make repo constructor raise inside the session block
            m["repo_cls"].side_effect = RuntimeError("unexpected DB error")

            await self.service.create_crew_progressive(request, None, gen_id)

            calls = m["sse"].broadcast_to_job.call_args_list
            event_types = [c.args[1].data["type"] for c in calls]
            # plan_ready should still have been sent before the error
            assert "plan_ready" in event_types
            assert "generation_failed" in event_types

    @pytest.mark.asyncio
    async def test_create_crew_progressive_tool_resolution_failure(self):
        """When tool resolution fails, continues without tools."""
        request = self._make_progressive_request(tools=["some-tool"])
        gen_id = "gen-tool-fail"

        with self._progressive_patches() as m:
            m["gtd"].side_effect = RuntimeError("tool resolution failed")

            await self.service.create_crew_progressive(request, None, gen_id)

            calls = m["sse"].broadcast_to_job.call_args_list
            event_types = [c.args[1].data["type"] for c in calls]
            assert "generation_complete" in event_types
