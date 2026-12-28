"""The steps a flow's starting-point and listener crews share (flow_crew_run)."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.flow_builder.modules import flow_crew_run as run

MODULE = "src.services.flow_builder.modules.flow_crew_run"


def _agent(role="Analyst", memory_disabled=False, tools=None):
    return SimpleNamespace(
        role=role, tools=tools or [], _kasal_memory_disabled=memory_disabled
    )


def _harness():
    harness = MagicMock()
    harness.process.side_effect = lambda name: f"process:{name}"
    return harness


class TestCrewSettings:
    def test_one_agent_per_role_in_task_order(self):
        first, same_role, other = _agent("A"), _agent("A"), _agent("B")
        tasks = [
            SimpleNamespace(agent=first),
            SimpleNamespace(agent=None),
            SimpleNamespace(agent=same_role),
            SimpleNamespace(agent=other),
        ]
        assert run.agents_by_role(tasks) == [first, other]

    def test_memory_is_off_when_every_agent_disabled_it(self):
        crew_row = SimpleNamespace(memory=True)
        agents = [_agent(memory_disabled=True), _agent("B", memory_disabled=True)]
        assert run.crew_memory_enabled(crew_row, agents, "crew") is False

    def test_memory_follows_the_crew_row_when_it_is_set(self):
        agents = [_agent()]
        assert (
            run.crew_memory_enabled(SimpleNamespace(memory=False), agents, "c") is False
        )
        assert run.crew_memory_enabled(SimpleNamespace(memory=None), agents, "c")
        assert run.crew_memory_enabled(None, agents, "c")

    @pytest.mark.parametrize(
        ("process", "expected"),
        [
            ("hierarchical", "process:hierarchical"),
            ("Hierarchical", "process:hierarchical"),
            ("sequential", "process:sequential"),
            (None, "process:sequential"),
        ],
    )
    def test_process_from_the_crew_row(self, process, expected):
        crew_row = SimpleNamespace(process=process)
        assert run.crew_process(_harness(), crew_row, "crew") == expected

    def test_kwargs_carry_the_rows_verbose_and_default_to_true(self):
        agents, tasks = [_agent()], [SimpleNamespace(agent=None)]
        quiet = run.crew_kwargs_for(
            _harness(),
            name="Crew",
            agents=agents,
            tasks=tasks,
            crew_data=SimpleNamespace(verbose=False, memory=None, process=None),
            crew_label="crew",
        )
        assert quiet["verbose"] is False
        assert quiet["agents"] is agents and quiet["tasks"] is tasks
        loud = run.crew_kwargs_for(
            _harness(),
            name="Crew",
            agents=agents,
            tasks=tasks,
            crew_data=None,
            crew_label="crew",
        )
        assert loud["verbose"] is True
        assert loud["memory"] is True
        assert loud["process"] == "process:sequential"
        assert "planning" not in loud


class TestPrepareCrewRun:
    def _prepare(self, callbacks, factory):
        crew = MagicMock()
        with (
            patch(
                "src.services.security.tool_capability_manifest."
                "run_crew_security_checks"
            ) as checks,
            patch(
                "src.services.execution.kernel.trace_context."
                "attach_execution_trace_context"
            ) as trace,
        ):
            job_id = run.prepare_crew_run(
                crew,
                {"name": "Crew"},
                context="flow crew 'Crew'",
                callbacks=callbacks,
                create_execution_callbacks=factory,
                group_context=None,
                group_id="grp-1",
            )
        return crew, job_id, checks, trace

    def test_callbacks_are_wired_for_the_job(self):
        step, task = MagicMock(), MagicMock()
        factory = MagicMock(return_value=(step, task))
        crew, job_id, checks, trace = self._prepare({"job_id": "job-1"}, factory)
        assert job_id == "job-1"
        assert crew.step_callback is step and crew.task_callback is task
        checks.assert_called_once_with(crew, context="flow crew 'Crew'")
        trace.assert_called_once_with(
            crew, {"name": "Crew"}, group_id="grp-1", job_id="job-1"
        )

    def test_without_a_job_no_callbacks_are_created(self):
        factory = MagicMock()
        _, job_id, checks, trace = self._prepare({}, factory)
        assert job_id is None
        factory.assert_not_called()
        checks.assert_called_once()
        assert trace.call_args.kwargs["job_id"] is None


class TestKickoff:
    @pytest.mark.asyncio
    async def test_returns_the_raw_output_and_passes_the_inputs(self):
        crew = MagicMock()
        crew.kickoff_async = AsyncMock(return_value=SimpleNamespace(raw="answer"))
        result = await run.kickoff_flow_crew(
            crew, {"topic": "x"}, [], crew_label="Crew", timeout_message="late"
        )
        assert result == "answer"
        crew.kickoff_async.assert_awaited_once_with(inputs={"topic": "x"})

    @pytest.mark.asyncio
    async def test_a_timeout_raises_with_the_callers_message(self):
        crew = MagicMock()
        with patch(f"{MODULE}.asyncio.wait_for", side_effect=asyncio.TimeoutError):
            with pytest.raises(TimeoutError, match="Crew 'X' timed out"):
                await run.kickoff_flow_crew(
                    crew,
                    {},
                    [],
                    crew_label="Crew",
                    timeout_message="Crew 'X' timed out",
                )

    @pytest.mark.asyncio
    async def test_any_other_failure_propagates(self):
        crew = MagicMock()
        crew.kickoff_async = AsyncMock(side_effect=ValueError("boom"))
        with pytest.raises(ValueError, match="boom"):
            await run.kickoff_flow_crew(
                crew, {}, [], crew_label="Crew", timeout_message="late"
            )

    def test_serializable_result(self):
        assert run.serializable_result(SimpleNamespace(raw="r")) == "r"
        assert run.serializable_result(SimpleNamespace(raw="")) == "namespace(raw='')"
        assert run.serializable_result(None) is None


class TestStoring:
    def test_output_is_stored_under_the_method_and_the_crew(self):
        state: dict[str, object] = {}
        run.store_crew_output(state, "out", "starting_point_0", "Crew")
        assert state == {"starting_point_0": "out", "Crew": "out"}

    def test_a_crew_without_a_name_writes_no_none_key(self):
        state: dict[object, object] = {}
        run.store_crew_output(state, "out", "listener_0", None)
        assert state == {"listener_0": "out"}

    def test_flow_state_is_none_without_a_writable_state(self):
        assert run.flow_state(SimpleNamespace(state=None)) is None
        assert run.flow_state(object()) is None
        state: dict[str, object] = {}
        assert run.flow_state(SimpleNamespace(state=state)) is state


class TestCicdArtifacts:
    def test_an_artifact_is_captured_once(self):
        state: dict[str, object] = {}
        answer = (
            '{"cicd_download_url": "/api/x", "cicd_type": "dashboard", '
            '"cicd_name": "Sales"}'
        )
        run.capture_cicd_artifact(state, "Crew", answer)
        run.capture_cicd_artifact(state, "Crew", answer)
        assert state["_cicd_artifacts"] == [
            {
                "cicd_download_url": "/api/x",
                "cicd_type": "dashboard",
                "cicd_name": "Sales",
            }
        ]

    def test_the_serialized_space_is_kept(self):
        state: dict[str, object] = {}
        run.capture_cicd_artifact(
            state,
            "Crew",
            {"cicd_download_url": "/api/g", "cicd_serialized_space": "{}"},
        )
        artifacts = state["_cicd_artifacts"]
        assert isinstance(artifacts, list)
        assert artifacts[0]["cicd_serialized_space"] == "{}"

    @pytest.mark.parametrize(
        "answer", ["{not json", "plain text", '{"other": 1}', None, ["x"]]
    )
    def test_output_without_an_artifact_changes_nothing(self, answer):
        state: dict[str, object] = {}
        run.capture_cicd_artifact(state, "Crew", answer)
        assert state == {}

    def test_a_malformed_stored_list_is_replaced(self):
        state: dict[str, object] = {"_cicd_artifacts": "garbage"}
        run.capture_cicd_artifact(state, "Crew", {"cicd_download_url": "/api/x"})
        artifacts = state["_cicd_artifacts"]
        assert isinstance(artifacts, list) and len(artifacts) == 1

    def test_non_dict_entries_do_not_break_the_dedupe(self):
        state: dict[str, object] = {"_cicd_artifacts": ["stray"]}
        run.capture_cicd_artifact(state, "Crew", {"cicd_download_url": "/api/x"})
        artifacts = state["_cicd_artifacts"]
        assert isinstance(artifacts, list) and len(artifacts) == 2
