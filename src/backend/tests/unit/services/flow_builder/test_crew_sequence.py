"""Crew sequence numbers follow the run order, not the config's listing order.

The example ``flow_ucmv_plus_validation.json`` lists the Validator listener
BEFORE the Generator it listens to. Numbered by listing order the crews were
config=1, validator=2, generator=3, and the approval of the gate behind the
Generator ("resume from 3") skipped the Validator and re-ran the Generator.
"""

import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.flow_builder.crew_sequence import (
    assign_crew_sequences,
    sequences_by_method,
)
from src.services.flow_builder.modules.skip_placeholder import (
    skip_placeholder,
    skipped_crew_of,
)


def _sp(method, task_id, name="start"):
    return (method, [task_id], [MagicMock()], name, MagicMock())


def _listener(method, crew_id, task_id, listen_to, name=None, tasks=None):
    return (
        method,
        crew_id,
        [task_id],
        tasks if tasks is not None else [MagicMock()],
        name or crew_id,
        listen_to,
        "NONE",
        MagicMock(),
    )


class TestAssignCrewSequences:
    def test_listener_listed_before_its_source_is_numbered_after_it(self):
        starting = [_sp("starting_point_0", "t-config")]
        listeners = [
            _listener("listener_0", "c-validator", "t-validator", ["t-generator"]),
            _listener("listener_1", "c-generator", "t-generator", ["t-config"]),
        ]
        assert sequences_by_method(starting, listeners) == {
            "starting_point_0": 1,
            "listener_1": 2,
            "listener_0": 3,
        }

    def test_a_config_already_in_run_order_keeps_its_numbers(self):
        starting = [_sp("sp0", "a"), _sp("sp1", "b")]
        listeners = [
            _listener("l0", "c0", "c", ["a"]),
            _listener("l1", "c1", "d", ["b"]),
            _listener("l2", "c2", "e", ["c", "d"]),
        ]
        assert assign_crew_sequences(starting, listeners) == [1, 2, 3, 4, 5]

    def test_ties_keep_build_order(self):
        starting = [_sp("sp0", "a")]
        listeners = [
            _listener("l0", "c0", "b", ["a"]),
            _listener("l1", "c1", "c", ["a"]),
        ]
        assert assign_crew_sequences(starting, listeners) == [1, 2, 3]

    def test_a_cycle_takes_the_remaining_numbers_in_build_order(self):
        starting = [_sp("sp0", "a")]
        listeners = [
            _listener("l0", "c0", "b", ["c"]),
            _listener("l1", "c1", "c", ["b"]),
        ]
        assert assign_crew_sequences(starting, listeners) == [1, 2, 3]

    def test_a_listener_without_tasks_or_targets_still_gets_a_number(self):
        starting = [_sp("sp0", "a")]
        listeners = [
            ("l0", "c0", [], [], "empty", [], "NONE", None),
            _listener("l1", "c1", "c", ["a"]),
        ]
        assert assign_crew_sequences(starting, listeners) == [1, 2, 3]

    def test_identical_method_names_are_numbered_by_position(self):
        """The skip policy numbers by position, so duplicates cannot collide."""
        listeners = [
            _listener("listener", "c0", "b", ["c"]),
            _listener("listener", "c1", "c", []),
        ]
        assert assign_crew_sequences([], listeners) == [2, 1]


def _real_async_method(*_args, **_kwargs):
    async def _method(self, *args, **kwargs):
        return None

    return _method


class TestResumeAfterGateWithOutOfOrderListeners:
    """The plus_validation shape, built by the real builder."""

    def _flow_inputs(self):
        agent = MagicMock()
        agent.role = "Agent"
        task = MagicMock()
        task.agent = agent
        starting = [
            (
                "starting_point_0",
                ["t-config"],
                [task],
                "Config",
                MagicMock(),
            )
        ]
        listeners = [
            _listener(
                "listener_0",
                "c-validator",
                "t-validator",
                ["t-generator"],
                name="Validator",
                tasks=[task],
            ),
            _listener(
                "listener_1",
                "c-generator",
                "t-generator",
                ["t-config"],
                name="Generator",
                tasks=[task],
            ),
        ]
        flow_config = {
            "listeners": [
                {"crewId": "c-validator", "name": "Validator"},
                {"crewId": "c-generator", "name": "Generator"},
            ],
            "edges": [
                {
                    "id": "e-gen",
                    "source": "c-config",
                    "target": "c-generator",
                    "data": {"hitl": {"enabled": True}},
                },
                {
                    "id": "e-val",
                    "source": "c-generator",
                    "target": "c-validator",
                    "data": {"hitl": {"enabled": True}},
                },
            ],
        }
        return starting, listeners, flow_config, agent, task

    async def _build(self, resume_from):
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        starting, listeners, flow_config, agent, task = self._flow_inputs()
        with patch(
            "src.services.flow_builder.modules.flow_builder.FlowMethodFactory"
        ) as factory:
            for name in (
                "create_starting_point_crew_method",
                "create_listener_method",
                "create_skipped_crew_method",
                "create_hitl_gate_method",
            ):
                getattr(factory, name).side_effect = _real_async_method
            await FlowBuilder._create_dynamic_flow(
                starting_points=starting,
                listener_crews=listeners,
                routers=[],
                all_agents={"Agent": agent},
                all_tasks={"t-config": task},
                flow_config=flow_config,
                callbacks={"job_id": "run-1"},
                group_context=None,
                resume_from_crew_sequence=resume_from,
                resume_from_execution_id="run-1" if resume_from else None,
                checkpoint_outputs={"Config": "cfg", "Generator": "gen"},
            )
        return factory

    @pytest.mark.asyncio
    async def test_gate_behind_generator_records_the_generator_sequence(self):
        factory = await self._build(resume_from=None)
        gates = {
            c.kwargs["gate_node_id"]: c.kwargs["crew_sequence"]
            for c in factory.create_hitl_gate_method.call_args_list
        }
        # The gate before the Validator follows the Generator (2), and the gate
        # before the Generator follows the Config crew (1) — even though the
        # Generator is listed after the Validator.
        assert gates == {"e-val": 2, "e-gen": 1}

    @pytest.mark.asyncio
    async def test_approval_resumes_at_the_validator(self):
        # The gate records 2; approving it resumes from 2 + 1.
        factory = await self._build(resume_from=3)
        skipped = {
            c.kwargs["crew_name"]
            for c in factory.create_skipped_crew_method.call_args_list
        }
        ran = {
            c.kwargs["crew_name"] for c in factory.create_listener_method.call_args_list
        }
        assert skipped == {"Config", "Generator"}
        assert ran == {"Validator"}


class TestSkipPlaceholderIsNotAnAnswer:
    def test_the_placeholder_and_its_text_are_recognised(self):
        placeholder = skip_placeholder("Config")
        assert skipped_crew_of(placeholder) == "Config"
        assert skipped_crew_of(str(placeholder)) == "Config"

    def test_a_real_answer_is_not(self):
        assert skipped_crew_of("the views were generated") is None
        assert skipped_crew_of({"status": "skipped", "reason": "x"}) is None
        assert skipped_crew_of({**skip_placeholder("Config"), "result": "real"}) is None
        assert skipped_crew_of(None) is None

    @pytest.mark.asyncio
    @pytest.mark.parametrize("rendered", [False, True])
    async def test_a_flow_ending_on_the_placeholder_fails(self, rendered):
        from src.services.flow_builder.backend_flow import BackendFlow
        from src.services.flow_builder.run_outcome import is_failed

        flow = BackendFlow(job_id="job-1", flow_id=uuid.uuid4())
        flow._flow_data = {
            "id": None,
            "name": "f",
            "crew_id": None,
            "nodes": [],
            "edges": [],
            "flow_config": {},
        }
        flow._config = {"callbacks": {}}
        placeholder = skip_placeholder("UCMV Config")
        engine_flow = MagicMock()
        engine_flow.starting_point_0 = MagicMock()
        engine_flow.kickoff_async = AsyncMock(
            return_value=str(placeholder) if rendered else placeholder
        )
        engine_flow.state = None

        with (
            patch.object(flow, "flow", new=AsyncMock(return_value=engine_flow)),
            patch("src.db.session._request_session"),
        ):
            result = await flow.kickoff()

        assert result["success"] is False
        assert is_failed(result)
        assert "UCMV Config" in result["error"]
        assert "checkpoint-resume placeholder" in result["error"]

    @pytest.mark.asyncio
    async def test_a_real_answer_still_succeeds(self):
        from src.services.flow_builder.backend_flow import BackendFlow

        flow = BackendFlow(job_id="job-1", flow_id=uuid.uuid4())
        flow._flow_data = {"id": None, "name": "f", "crew_id": None}
        flow._config = {"callbacks": {}}
        engine_flow = MagicMock()
        engine_flow.starting_point_0 = MagicMock()
        engine_flow.kickoff_async = AsyncMock(return_value="the views")
        engine_flow.state = None
        with (
            patch.object(flow, "flow", new=AsyncMock(return_value=engine_flow)),
            patch("src.db.session._request_session"),
        ):
            result = await flow.kickoff()
        assert result["success"] is True
        assert "error" not in result
