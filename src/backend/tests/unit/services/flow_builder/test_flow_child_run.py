"""The flow subprocess's run on its loop (flow_builder/flow_child_run.py)."""

import sys
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.execution.run_tenant import RunTenantError
from src.services.flow_builder import flow_child_run
from src.services.flow_builder.flow_child_run import FlowChildRun
from src.utils.auth_store import AuthStoreNotRegistered

MODULE = "src.services.flow_builder.flow_child_run"


def _run(**overrides):
    fields = dict(
        execution_id="exec-1",
        flow_config={"flow_id": "f-1", "run_name": "nightly"},
        group_context=MagicMock(primary_group_id="g-1"),
        group_id="g-1",
        log_queue=None,
        log=MagicMock(),
    )
    fields.update(overrides)
    return FlowChildRun(**fields)


def _sessions(session=None):
    async def gen():
        yield session or MagicMock()

    return MagicMock(side_effect=lambda: gen())


class TestTheAuthStoreFailsClosed:
    async def test_a_child_that_cannot_reach_the_auth_store_does_not_run(self):
        """Opening the child database primes the run's credential; an
        unregistered auth store there is the fail-closed signal and must reach
        the entry point, not be logged as a non-fatal Lakebase hiccup."""
        with (
            patch(
                "src.services.execution.subprocess_bootstrap.open_child_database",
                new=AsyncMock(side_effect=AuthStoreNotRegistered("not registered")),
            ),
            patch(f"{MODULE}._install_run_hooks", new=AsyncMock()) as hooks,
        ):
            with pytest.raises(AuthStoreNotRegistered):
                await flow_child_run.run_flow_body(_run())
        hooks.assert_not_awaited()


class TestAdoptGroupContext:
    def test_sets_the_tenant_and_the_obo_token(self):
        context = MagicMock(primary_group_id="g-1")
        user_context = MagicMock()
        user_context.get_group_context.return_value = context
        with (
            patch("src.utils.user_context.UserContext", user_context),
            patch("src.services.execution.run_tenant.UserContext", user_context),
        ):
            group_id = flow_child_run.adopt_group_context(
                context, {"user_token": "tok"}, MagicMock()
            )
        assert group_id == "g-1"
        user_context.set_group_context.assert_called_once_with(context)
        user_context.set_user_token.assert_called_once_with("tok")

    def test_no_context_stops_the_run_and_sets_nothing(self):
        user_context = MagicMock()
        with patch("src.utils.user_context.UserContext", user_context):
            with pytest.raises(RunTenantError, match="no teamspace"):
                flow_child_run.adopt_group_context(None, {}, MagicMock())
        user_context.set_group_context.assert_not_called()

    def test_a_context_that_did_not_stick_stops_the_run(self):
        user_context = MagicMock()
        user_context.get_group_context.return_value = None
        with (
            patch("src.services.execution.run_tenant.UserContext", user_context),
            pytest.raises(RunTenantError, match="did not take effect"),
        ):
            flow_child_run.adopt_group_context(
                MagicMock(primary_group_id="g-1"), {}, MagicMock()
            )

    def test_a_context_without_a_teamspace_stops_the_run(self):
        user_context = MagicMock()
        with (
            patch("src.services.execution.run_tenant.UserContext", user_context),
            pytest.raises(RunTenantError, match="names no teamspace"),
        ):
            flow_child_run.adopt_group_context(
                MagicMock(primary_group_id=None), {}, MagicMock()
            )
        user_context.set_group_context.assert_not_called()


class TestConfigureMlflow:
    async def test_an_unreadable_workspace_config_leaves_mlflow_off(self):
        from src.core.exceptions import KasalError

        service = MagicMock()
        service.get_databricks_config = AsyncMock(
            side_effect=KasalError(detail="Error getting Databricks configuration")
        )
        configure = AsyncMock()
        with (
            patch("src.db.database_router.get_smart_db_session", _sessions()),
            patch(
                "src.services.databricks.workspace.service.DatabricksService",
                return_value=service,
            ),
            patch(
                "src.services.mlflow.mlflow_setup.configure_mlflow_in_subprocess",
                configure,
            ),
        ):
            assert await flow_child_run._configure_mlflow(_run()) is None
        configure.assert_not_awaited()

    async def test_configured_for_the_run_group(self):
        service = MagicMock()
        service.get_databricks_config = AsyncMock(return_value=MagicMock())
        result = MagicMock(tracing_ready=True, error=None)
        with (
            patch("src.db.database_router.get_smart_db_session", _sessions()),
            patch(
                "src.services.databricks.workspace.service.DatabricksService",
                return_value=service,
            ) as service_class,
            patch(
                "src.services.mlflow.mlflow_setup.configure_mlflow_in_subprocess",
                new=AsyncMock(return_value=result),
            ),
        ):
            assert await flow_child_run._configure_mlflow(_run()) is result
        assert service_class.call_args.kwargs["group_id"] == "g-1"


class TestCloseRunLoop:
    def _close(self, loop, stop_error=None):
        calls = []
        with (
            patch(
                f"{MODULE}._stop_run_services",
                side_effect=stop_error or (lambda *a: calls.append("stop")),
            ),
            patch(
                "src.services.memory.storage.bridge_loop.shutdown_bridge_loop",
                side_effect=lambda **k: calls.append("bridge"),
            ),
            patch(
                "src.db.loop_operations._dispose_thread_local_lakebase",
                side_effect=lambda _loop: calls.append("dispose"),
            ),
        ):
            loop.close.side_effect = lambda: calls.append("close")
            flow_child_run.close_run_loop(loop, MagicMock())
        return calls

    def test_lakebase_is_disposed_before_the_loop_closes(self):
        """Disposing on a closed loop raises "Event loop is closed", which
        SQLAlchemy reports as a non-checked-in connection."""
        assert self._close(MagicMock()) == ["stop", "bridge", "dispose", "close"]

    def test_the_loop_is_closed_even_when_a_step_raises(self):
        loop = MagicMock()
        with pytest.raises(RuntimeError):
            self._close(loop, stop_error=RuntimeError("boom"))
        loop.close.assert_called_once()


class TestLitellmClients:
    def test_not_imported_just_to_close_nothing(self):
        loop = MagicMock()
        with patch.dict(sys.modules):
            sys.modules.pop("litellm", None)
            flow_child_run._close_litellm_clients(loop)
        loop.run_until_complete.assert_not_called()
