"""The crew subprocess's run on its loop (agent_builder/crew_child_run.py)."""

import os
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.agent_builder import crew_child_run
from src.services.agent_builder.crew_child_run import CrewChildRun
from src.services.execution.run_tenant import RunTenantError
from src.utils.auth_store import AuthStoreNotRegistered

MODULE = "src.services.agent_builder.crew_child_run"


def _run(**overrides):
    fields = dict(
        execution_id="exec-1",
        crew_config={"agents": [{"role": "a"}], "tasks": [{"name": "t"}]},
        inputs=None,
        group_context=MagicMock(primary_group_id="g-1"),
        log_queue=None,
        log=MagicMock(),
    )
    fields.update(overrides)
    return CrewChildRun(**fields)


def _sessions():
    async def gen():
        yield MagicMock()

    return MagicMock(side_effect=lambda: gen())


class TestTheAuthStoreFailsClosed:
    async def test_opening_the_child_database(self):
        """The run's credential is primed there; an unregistered auth store must
        stop the run, not read as a non-fatal Lakebase hiccup."""
        with (
            patch(
                "src.services.execution.subprocess_bootstrap.open_child_database",
                new=AsyncMock(side_effect=AuthStoreNotRegistered("not registered")),
            ),
            patch(f"{MODULE}._load_workspace_config", new=AsyncMock()) as load,
        ):
            with pytest.raises(AuthStoreNotRegistered):
                await crew_child_run.prepare_and_run(_run())
        load.assert_not_awaited()

    async def test_exporting_the_workspace_host(self):
        with patch(
            "src.utils.databricks_auth.get_auth_context",
            new=AsyncMock(side_effect=AuthStoreNotRegistered("not registered")),
        ):
            with pytest.raises(AuthStoreNotRegistered):
                await crew_child_run._export_workspace_host(_run())


class TestWorkspaceConfig:
    async def test_an_unreadable_config_leaves_mlflow_off(self):
        from src.core.exceptions import KasalError

        service = MagicMock()
        service.get_databricks_config = AsyncMock(
            side_effect=KasalError(detail="Error getting Databricks configuration")
        )
        with (
            patch("src.db.database_router.get_smart_db_session", _sessions()),
            patch(
                "src.services.databricks.workspace.service.DatabricksService",
                return_value=service,
            ),
            patch(f"{MODULE}._export_workspace_host", new=AsyncMock()) as export,
        ):
            assert await crew_child_run._load_workspace_config(_run()) is None
        export.assert_not_awaited()

    async def test_the_host_is_exported_once_and_never_overwritten(self):
        auth = MagicMock(workspace_url="https://example.com", auth_method="spn")
        with (
            patch(
                "src.utils.databricks_auth.get_auth_context",
                new=AsyncMock(return_value=auth),
            ),
            patch.dict(os.environ, {}, clear=False),
        ):
            os.environ.pop("DATABRICKS_HOST", None)
            await crew_child_run._export_workspace_host(_run())
            assert os.environ["DATABRICKS_HOST"] == "https://example.com"
            auth.workspace_url = "https://other.example.com"
            await crew_child_run._export_workspace_host(_run())
            assert os.environ["DATABRICKS_HOST"] == "https://example.com"


class TestMemoryIsReadThroughTheEngine:
    def test_the_binding_memory_is_wired_and_returned(self):
        """Under CrewAI the crew's ``memory`` field is False and Kasal's memory
        is elsewhere; end-of-run maintenance used to receive that False."""
        kasal_memory = object()
        crew = MagicMock(memory=False)
        engine = MagicMock()
        engine.crew_memory.return_value = kasal_memory
        with (
            patch(
                "src.services.execution.harnesses.active_harness", return_value=engine
            ),
            patch(
                "src.services.memory.run.recall.make_memory_context_provider",
                return_value="provider",
            ) as provider,
            patch(
                "src.services.memory.run.persist.make_memory_output_sink",
                return_value="sink",
            ),
        ):
            assert crew_child_run._wire_memory(_run(), crew) is kasal_memory
        assert provider.call_args.args[0] is kasal_memory
        engine.wire_memory.assert_called_once_with(
            crew, provider="provider", sink="sink"
        )

    async def test_that_memory_is_drained_even_when_the_crew_fails(self):
        memory = object()
        with (
            patch(
                "src.services.execution.subprocess_bootstrap.open_child_database",
                new=AsyncMock(return_value=False),
            ),
            patch(f"{MODULE}._load_workspace_config", new=AsyncMock()),
            patch(
                "src.services.mlflow.mlflow_setup.configure_mlflow_in_subprocess",
                new=AsyncMock(),
            ),
            patch("src.db.database_router.get_smart_db_session", _sessions()),
            patch(
                f"{MODULE}._prepare_crew",
                new=AsyncMock(return_value=(MagicMock(), None)),
            ),
            patch(f"{MODULE}._install_crew_hooks", new=AsyncMock()),
            patch(f"{MODULE}._wire_memory", return_value=memory),
            patch(
                f"{MODULE}._kickoff", new=AsyncMock(side_effect=RuntimeError("crew"))
            ),
            patch(f"{MODULE}.drain_run_memory", new=AsyncMock()) as drain,
        ):
            with pytest.raises(RuntimeError, match="crew"):
                await crew_child_run.prepare_and_run(_run())
        assert drain.await_args.args[2] is memory


def _recording_sessions(calls):
    """A router that, like the real one, commits after its single yield."""

    async def gen():
        try:
            yield MagicMock()
        except Exception:
            calls.append("session-rollback")
            raise
        calls.append("session-commit")

    return MagicMock(side_effect=lambda: gen())


class TestTheRunSessionIsClosedNotAbandoned:
    """The run's router session used to be left suspended at its yield, so its
    commit and close never ran and a later routed block in the task reused it."""

    def _patches(self, calls, kickoff):
        async def finish(*args):
            calls.append("finish")

        return [
            patch(
                "src.services.execution.subprocess_bootstrap.open_child_database",
                new=AsyncMock(return_value=False),
            ),
            patch(f"{MODULE}._load_workspace_config", new=AsyncMock()),
            patch(
                "src.services.mlflow.mlflow_setup.configure_mlflow_in_subprocess",
                new=AsyncMock(),
            ),
            patch(
                "src.db.database_router.get_smart_db_session",
                _recording_sessions(calls),
            ),
            patch(
                f"{MODULE}._prepare_crew",
                new=AsyncMock(return_value=(MagicMock(), None)),
            ),
            patch(f"{MODULE}._install_crew_hooks", new=AsyncMock()),
            patch(f"{MODULE}._wire_memory", return_value=None),
            patch(f"{MODULE}._kickoff", new=kickoff),
            patch(f"{MODULE}.drain_run_memory", new=AsyncMock()),
            patch(f"{MODULE}._finish", side_effect=finish),
        ]

    async def _prepare_and_run(self, calls, kickoff):
        patches = self._patches(calls, kickoff)
        for active in patches:
            active.start()
        try:
            return await crew_child_run.prepare_and_run(_run())
        finally:
            for active in reversed(patches):
                active.stop()

    async def test_it_is_committed_before_completion_is_announced(self):
        calls = []
        result = await self._prepare_and_run(calls, AsyncMock(return_value="out"))
        assert result == "out"
        assert calls == ["session-commit", "finish"]

    async def test_a_failed_crew_rolls_it_back(self):
        calls = []
        with pytest.raises(RuntimeError, match="crew"):
            await self._prepare_and_run(
                calls, AsyncMock(side_effect=RuntimeError("crew"))
            )
        assert calls == ["session-rollback"]


class TestStageToolConfig:
    def test_group_inputs_and_token_go_in_before_tools_are_built(self):
        run = _run(
            crew_config={"user_token": "tok"},
            inputs={"tenant_id": "t-1"},
        )
        assert crew_child_run._stage_tool_config(run) == "tok"
        assert run.crew_config["group_id"] == "g-1"
        assert run.crew_config["inputs"] == {"inputs": {"tenant_id": "t-1"}}

    def test_an_existing_group_is_kept(self):
        run = _run(crew_config={"group_id": "from-payload"})
        crew_child_run._stage_tool_config(run)
        assert run.crew_config["group_id"] == "from-payload"

    def test_inputs_that_are_not_a_mapping_are_left_alone(self):
        run = _run(crew_config={"inputs": "text"}, inputs={"a": 1})
        crew_child_run._stage_tool_config(run)
        assert run.crew_config["inputs"] == "text"
        run.log.warning.assert_called()


class TestPrepareFailureReason:
    @pytest.mark.parametrize(
        "config, reason",
        [
            ({"agents": [1], "tasks": []}, " — crew has no tasks"),
            ({"agents": [], "tasks": []}, " — crew has no tasks"),
            ({"agents": [], "tasks": [1]}, " — crew has no agents"),
            ({"agents": [1], "tasks": [1]}, ""),
        ],
    )
    def test_reason(self, config, reason):
        assert crew_child_run._missing_section(config) == reason


class TestAdoptCrewGroupContext:
    def test_no_group_id_stops_the_run_and_sets_nothing(self):
        from src.services.execution.run_tenant import RunTenantError

        user_context = MagicMock()
        with patch("src.utils.user_context.UserContext", user_context):
            with pytest.raises(RunTenantError, match="no teamspace"):
                crew_child_run.adopt_crew_group_context({}, None, MagicMock())
        user_context.set_group_context.assert_not_called()

    def test_the_token_reaches_the_llm_callback_threads(self):
        user_context = MagicMock()
        # The context reads back as the one just set, as the real ContextVar does.
        user_context.get_group_context.side_effect = lambda: (
            user_context.set_group_context.call_args.args[0]
        )
        with (
            patch("src.utils.user_context.UserContext", user_context),
            patch("src.services.execution.run_tenant.UserContext", user_context),
            patch("src.services.llm.manager.set_subprocess_user_token") as thread_token,
        ):
            crew_child_run.adopt_crew_group_context(
                {"group_id": "g-1", "user_token": "tok"}, None, MagicMock()
            )
        context = user_context.set_group_context.call_args.args[0]
        assert context.group_ids == ["g-1"]
        assert context.group_email == "g-1@subprocess"
        user_context.set_user_token.assert_called_once_with("tok")
        thread_token.assert_called_once_with("tok")

    def test_a_context_that_did_not_take_stops_the_run(self):
        user_context = MagicMock()
        user_context.get_group_context.return_value = None
        with (
            patch("src.services.execution.run_tenant.UserContext", user_context),
            pytest.raises(RunTenantError, match="did not take effect"),
        ):
            crew_child_run.adopt_crew_group_context(
                {"group_id": "g-1"}, None, MagicMock()
            )


class TestContextWindows:
    def test_databricks_models_are_registered(self):
        sizes = {}
        configs = {
            "dbrx": {"provider": "databricks", "context_window": 32000},
            "gpt": {"provider": "openai", "context_window": 128000},
        }
        with (
            patch("src.core.llm.transport.LLM_CONTEXT_WINDOW_SIZES", sizes),
            patch("src.seeds.model_configs.MODEL_CONFIGS", configs),
        ):
            crew_child_run.register_databricks_context_windows(MagicMock())
        assert sizes == {"databricks/dbrx": 32000}


class TestCrewOutput:
    def test_raw_text_when_there_is_one(self):
        assert crew_child_run.crew_output(MagicMock(raw="answer")) == "answer"

    def test_text_otherwise(self):
        assert crew_child_run.crew_output({"a": 1}) == "{'a': 1}"


class TestCloseRunLoop:
    def test_the_pipe_closes_before_the_database_work_finishes(self):
        calls, loop = [], MagicMock()
        loop.close.side_effect = lambda: calls.append("close")
        with (
            patch(
                "src.services.execution.event_pipe.close_active_pipe_writer",
                side_effect=lambda: calls.append("pipe"),
            ),
            patch(
                "src.services.execution.subprocess_bootstrap.finish_database_work",
                side_effect=lambda *a: calls.append("database"),
            ),
        ):
            crew_child_run.close_run_loop(loop)
        assert calls == ["pipe", "database", "close"]

    def test_the_loop_is_closed_even_when_a_step_raises(self):
        loop = MagicMock()
        with patch(
            "src.services.execution.event_pipe.close_active_pipe_writer",
            side_effect=RuntimeError("boom"),
        ):
            with pytest.raises(RuntimeError):
                crew_child_run.close_run_loop(loop)
        loop.close.assert_called_once()
