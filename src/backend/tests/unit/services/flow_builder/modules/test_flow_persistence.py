"""Flow state persistence: applied once, Kasal-backed, and never silently skipped."""

from unittest.mock import MagicMock, patch

import pytest

from tests.unit.helpers.harness_double import (
    _fake_start,
    _patches,
    patch_flow_modules,
)


def _make_task(task_id="t1", agent_role="Agent1"):
    t = MagicMock()
    t.agent = MagicMock()
    t.agent.role = agent_role
    t.description = "do stuff"
    t.expected_output = "done"
    t.async_execution = False
    return t


class TestCreateDynamicFlowPersistence:
    """Persistence decorator application."""

    @pytest.mark.asyncio
    async def test_persist_decorator_applied(self):
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = _make_task("t1")
        factory = p["FlowMethodFactory"]
        factory.create_starting_point_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "ok")
        )

        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]

        mock_persist = MagicMock()
        # persist()(...) should return a class — we make it return a class factory
        mock_persist.return_value = lambda cls: cls

        with patch_flow_modules(p):
            with patch("src.services.flow_builder.runtime.persist", mock_persist):
                flow = await FlowBuilder._create_dynamic_flow(
                    sp,
                    [],
                    [],
                    {},
                    {"t1": task1},
                    flow_config={
                        "state": {},
                        "persistence": {"enabled": True, "level": "flow"},
                    },
                    restore_uuid="uuid-123",
                )
                assert flow is not None
                mock_persist.assert_called_once()

    @pytest.mark.asyncio
    async def test_persistence_is_kasal_backed_and_tenanted(self):
        """The flow persists into Kasal's own store, stamped with the run's group.

        There used to be a fallback to the runtime's default SQLite file, the
        one store with no tenant column, taken whenever this step raised.
        """
        from src.services.flow_builder.kasal_flow_persistence import (
            KasalFlowPersistence,
        )
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = _make_task("t1")
        p["FlowMethodFactory"].create_starting_point_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "ok")
        )
        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]
        mock_persist = MagicMock(return_value=lambda cls: cls)

        with patch_flow_modules(p):
            with patch("src.services.flow_builder.runtime.persist", mock_persist):
                await FlowBuilder._create_dynamic_flow(
                    sp,
                    [],
                    [],
                    {},
                    {"t1": task1},
                    flow_config={"state": {}, "persistence": {"enabled": True}},
                    group_id="group-a",
                )

        backend = mock_persist.call_args.kwargs["persistence"]
        assert isinstance(backend, KasalFlowPersistence)
        assert backend._group_id == "group-a"
        mock_persist.assert_called_once()

    @pytest.mark.asyncio
    async def test_a_persistence_failure_fails_the_build(self):
        """A flow that asked for checkpoints does not silently run without them.

        It used to log a warning and build the flow anyway: a HITL gate or a
        conversation then had nothing to resume from.
        """
        from src.services.flow_builder.modules.flow_builder import FlowBuilder

        p = _patches()
        task1 = _make_task("t1")
        p["FlowMethodFactory"].create_starting_point_crew_method = MagicMock(
            return_value=_fake_start()(lambda self: "ok")
        )
        sp = [("starting_point_0", ["t1"], [task1], "Crew1", {})]
        mock_persist = MagicMock(side_effect=RuntimeError("persist boom"))

        with patch_flow_modules(p):
            with patch("src.services.flow_builder.runtime.persist", mock_persist):
                with pytest.raises(RuntimeError, match="persist boom"):
                    await FlowBuilder._create_dynamic_flow(
                        sp,
                        [],
                        [],
                        {},
                        {"t1": task1},
                        flow_config={"state": {}, "persistence": {"enabled": True}},
                    )
