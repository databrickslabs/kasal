"""The terminal status is announced when the work finishes, not at process exit.

Both subprocess paths used to leave the final status to the PARENT, whose
finally block cannot run until the subprocess returns. Everything between the
run finishing and the process exiting — MLflow's post-execution flush, the OTel
shutdown, and MLflow's "flushing the async trace logging queue before program
exit" — therefore sat between a run being done and the UI being told: ~10s on a
crew, ~5s on a flow. The UI fell back to its 10s reconciliation poll, so a
finished run took a long time to look finished.

These tests drive each path's finish step and record the order its calls land
in. A failed announcement is fail-open; that is ``announce_early``'s contract,
tested in test_child_run.py.
"""

from unittest.mock import MagicMock, patch

import pytest

from src.services.agent_builder import crew_child_run
from src.services.flow_builder import flow_child_run


def _record(calls, name, returns=None):
    def side_effect(*args, **kwargs):
        calls.append(name)
        return returns

    return side_effect


def _async_record(calls, name, returns=None):
    async def side_effect(*args, **kwargs):
        calls.append(name)
        return returns

    return side_effect


def _crew_run():
    return crew_child_run.CrewChildRun(
        execution_id="exec-1",
        crew_config={},
        inputs=None,
        group_context=MagicMock(primary_group_id="g-1"),
        log_queue=None,
        log=MagicMock(),
    )


class TestCrewAnnouncesBeforeTeardown:
    async def _finish(self, result):
        calls, announced = [], []

        async def announce(execution_id, announcement, log, label):
            calls.append("announce")
            announced.append(announcement)

        with (
            patch.object(crew_child_run, "announce_early", side_effect=announce),
            patch(
                "src.services.mlflow.mlflow_setup.post_execution_mlflow_cleanup",
                side_effect=_async_record(calls, "mlflow-cleanup"),
            ),
            patch(
                "src.services.otel_tracing.shutdown_provider",
                side_effect=_record(calls, "otel-shutdown"),
            ),
            patch(
                "src.services.tools.mcp_handler.stop_all_adapters",
                side_effect=_async_record(calls, "mcp-stop"),
            ),
        ):
            await crew_child_run._finish(_crew_run(), result, None)
        return calls, announced[0]

    async def test_the_announcement_precedes_teardown(self):
        calls, _ = await self._finish(MagicMock(raw="answer"))
        assert calls == ["announce", "mlflow-cleanup", "otel-shutdown", "mcp-stop"], (
            "the completion announcement has moved behind teardown again — "
            "that is the ~10s delay this exists to prevent"
        )

    async def test_it_carries_the_result(self):
        """Status alone would leave the UI fetching an empty result.

        The parent later upgrades this plain answer to the A2UI-composed
        surface, which it can only build once the subprocess has exited.
        """
        _, announcement = await self._finish(MagicMock(raw="answer"))
        assert announcement == {
            "status": "COMPLETED",
            "message": "Crew execution completed",
            "result": "answer",
        }

    async def test_a_result_without_raw_text_is_announced_as_text(self):
        _, announcement = await self._finish({"answer": 42})
        assert announcement["result"] == "{'answer': 42}"


class TestFlowAnnouncesBeforeTeardown:
    def _patches(self, flow_result, calls):
        harness = MagicMock()
        harness.event_bridge.return_value.__exit__ = MagicMock(return_value=False)

        async def sessions():
            # Like the real router: one yield, then commit (or roll back).
            try:
                yield MagicMock()
            except Exception:
                calls.append("session-rollback")
                raise
            calls.append("session-commit")

        return [
            patch("src.db.database_router.get_smart_db_session", new=sessions),
            patch(
                "src.services.flow_builder.flow_runner_service.FlowRunnerService",
                MagicMock(),
            ),
            patch(
                "src.services.execution.harnesses.active_harness",
                return_value=harness,
            ),
            patch(
                "src.services.mlflow.mlflow_setup.execute_with_mlflow_trace_async",
                side_effect=_async_record(calls, "run", flow_result),
            ),
            patch(
                "src.services.mlflow.mlflow_setup.post_execution_mlflow_cleanup",
                side_effect=_async_record(calls, "mlflow-cleanup"),
            ),
            patch.object(
                flow_child_run,
                "announce_early",
                side_effect=_async_record(calls, "announce"),
            ),
            patch.object(
                flow_child_run,
                "drain_run_memory",
                side_effect=_async_record(calls, "drain"),
            ),
        ]

    async def _finish(self, flow_result):
        calls, recorder = [], MagicMock()
        recorder.finish.side_effect = _record(calls, "checkpoint")
        run = flow_child_run.FlowChildRun(
            execution_id="exec-1",
            flow_config={"flow_id": "f-1"},
            group_context=None,
            group_id="g-1",
            log_queue=None,
            log=MagicMock(),
        )
        patches = self._patches(flow_result, calls)
        for active in patches:
            active.start()
        try:
            await flow_child_run._run_and_finish(run, None, recorder)
        finally:
            for active in reversed(patches):
                active.stop()
        return calls

    async def test_the_announcement_precedes_teardown(self):
        calls = await self._finish({"status": "completed", "result": "ok"})
        assert calls == [
            "run",
            "session-commit",
            "checkpoint",
            "announce",
            "drain",
            "mlflow-cleanup",
        ], "the run's session must be committed, and before the outcome is announced"

    async def test_a_flow_that_raises_rolls_its_session_back(self):
        calls, recorder = [], MagicMock()
        run = flow_child_run.FlowChildRun(
            execution_id="exec-1",
            flow_config={"flow_id": "f-1"},
            group_context=None,
            group_id="g-1",
            log_queue=None,
            log=MagicMock(),
        )
        patches = self._patches(None, calls)
        patches[3] = patch(
            "src.services.mlflow.mlflow_setup.execute_with_mlflow_trace_async",
            side_effect=RuntimeError("flow"),
        )
        for active in patches:
            active.start()
        try:
            with pytest.raises(RuntimeError, match="flow"):
                await flow_child_run._run_and_finish(run, None, recorder)
        finally:
            for active in reversed(patches):
                active.stop()
        assert calls == ["session-rollback"]
        recorder.finish.assert_not_called()

    async def test_a_hitl_pause_is_not_announced(self):
        calls = await self._finish({"paused_for_approval": True})
        assert "announce" not in calls
        assert calls[-1] == "mlflow-cleanup"

    def test_it_uses_the_shared_uppercase_status(self):
        """Not FlowExecutionStatus, whose values are lowercase.

        Mixing the two is how a finished run once ended up sitting at a
        lowercase "running" that nothing recognised as terminal.
        """
        from src.services.flow_builder.run_outcome import early_announcement

        failed = {"status": "failed", "error": "boom"}
        assert early_announcement({"result": "answer"})["status"] == "COMPLETED"
        assert early_announcement(failed)["status"] == "FAILED"
