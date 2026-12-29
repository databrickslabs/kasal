"""run_flow_in_process on a real loop with every collaborator stubbed."""

from contextlib import ExitStack
from dataclasses import dataclass, field
from typing import Optional
from unittest.mock import AsyncMock, MagicMock, patch

from .support import make_group_context, std_stream_patches


@dataclass
class FlowRunStubs:
    """How the collaborators of one in-process ``run_flow_in_process`` behave."""

    group_context: object = None
    flow_result: object = field(
        default_factory=lambda: {"status": "COMPLETED", "result": "ok"}
    )
    #: run_flow raises RuntimeError with this message.
    flow_error: Optional[str] = None
    #: What DatabricksService.get_databricks_config returns, or raises.
    workspace_config: object = None
    workspace_config_error: Optional[Exception] = None
    #: What configure_mlflow_in_subprocess returns.
    mlflow_result: object = None
    mlflow_cleanup_error: Optional[Exception] = None
    writer_error: bool = False
    bridge_error: bool = False
    tracer_error: bool = False
    #: Side effects of the tracer provider's add_span_processor calls.
    span_processor_effects: Optional[list] = None
    #: Modules the run imports as missing (None in sys.modules).
    missing_modules: tuple = ()
    flow_inputs: Optional[dict] = None


def _mlflow_setup_result(*, tracing_ready, error=None):
    """A configure_mlflow_in_subprocess result outside UC trace-storage mode."""
    result = MagicMock()
    result.tracing_ready = tracing_ready
    result.error = error
    result.uc_trace_storage = False
    result.otel_exporter_active = False
    return result


def _flow_runner(stubs):
    async def run_flow(**kwargs):
        if stubs.flow_error:
            raise RuntimeError(stubs.flow_error)
        return stubs.flow_result

    runner = MagicMock()
    runner.run_flow = run_flow
    return runner


def _session_context():
    context = AsyncMock()
    context.__aenter__ = AsyncMock(return_value=AsyncMock())
    context.__aexit__ = AsyncMock(return_value=False)
    return context


def _user_context(group_context):
    verified = MagicMock()
    verified.primary_group_id = getattr(group_context, "primary_group_id", None)
    user_context = MagicMock()
    user_context.get_group_context = MagicMock(return_value=verified)
    return user_context


async def _pass_through_trace(kickoff_coro_fn=None, **kwargs):
    return await kickoff_coro_fn(**kwargs)


def _run_patches(stubs):
    """Patch target -> replacement for one stubbed run."""
    std = std_stream_patches()
    writer = MagicMock()
    writer.ensure_writer_started = AsyncMock(
        side_effect=RuntimeError("trace_init") if stubs.writer_error else None
    )
    writer.stop_writer = AsyncMock()
    workspace = MagicMock()
    workspace.get_databricks_config = AsyncMock(
        return_value=stubs.workspace_config, side_effect=stubs.workspace_config_error
    )
    provider = MagicMock()
    if stubs.span_processor_effects is not None:
        provider.add_span_processor = MagicMock(
            side_effect=stubs.span_processor_effects
        )
    bootstrap = "src.services.execution.subprocess_bootstrap"
    mlflow_setup = "src.services.mlflow.mlflow_setup"
    targets = {
        f"{bootstrap}.suppress_stdout_stderr": std["suppress"],
        f"{bootstrap}.restore_stdout_stderr": std["restore"],
        f"{bootstrap}.configure_subprocess_logging": std["configure"],
        "signal.signal": MagicMock(),
        # The run registers its checkpoint recorder and observers on the bus;
        # keep them off the real one.
        "src.core.events.event_bus": MagicMock(),
        "src.services.execution.logs.writer_task.LogWriterTask": writer,
        "src.utils.user_context.UserContext": _user_context(stubs.group_context),
        "src.db.session.async_session_factory": MagicMock(
            return_value=_session_context()
        ),
        "src.services.flow_builder.flow_runner_service.FlowRunnerService": MagicMock(
            return_value=_flow_runner(stubs)
        ),
        "src.services.databricks.workspace.service.DatabricksService": MagicMock(
            return_value=workspace
        ),
        f"{mlflow_setup}.configure_mlflow_in_subprocess": AsyncMock(
            return_value=stubs.mlflow_result
        ),
        f"{mlflow_setup}.execute_with_mlflow_trace_async": _pass_through_trace,
        f"{mlflow_setup}.post_execution_mlflow_cleanup": AsyncMock(
            side_effect=stubs.mlflow_cleanup_error
        ),
        "src.services.mlflow.tracing.cleanup_async_db_connections": MagicMock(),
        "src.services.otel_tracing.run_pipeline.create_kasal_tracer_provider": MagicMock(
            return_value=provider,
            side_effect=RuntimeError("otel fail") if stubs.tracer_error else None,
        ),
        "src.services.otel_tracing.shutdown_provider": MagicMock(),
    }
    if stubs.bridge_error:
        targets["src.services.otel_tracing.event_bridge.OTelEventBridge"] = MagicMock(
            side_effect=RuntimeError("bridge_fail")
        )
    return targets


def _run_with_stubs(stubs):
    """run_flow_in_process on a real event loop, every collaborator stubbed."""
    from src.services.flow_builder.process_executor import run_flow_in_process

    config = {"k": "v", "user_token": "tok"}
    if stubs.flow_inputs is not None:
        config["inputs"] = stubs.flow_inputs
    with ExitStack() as stack:
        for target, replacement in _run_patches(stubs).items():
            stack.enter_context(patch(target, replacement))
        if stubs.missing_modules:
            stack.enter_context(
                patch.dict("sys.modules", dict.fromkeys(stubs.missing_modules))
            )
        return run_flow_in_process(
            "deep_exec", config, group_context=stubs.group_context
        )


class TestRunFlowInProcessDeep:
    """run_flow_in_process on a real loop: success, setup failures, flow failures."""

    def test_deep_success(self):
        assert (
            _run_with_stubs(FlowRunStubs(group_context=make_group_context()))["status"]
            == "COMPLETED"
        )

    def test_child_opens_its_own_database(self):
        """The child re-activates Lakebase itself; the parent's swap is not inherited."""
        opened = AsyncMock(return_value=True)
        with patch(
            "src.services.execution.subprocess_bootstrap.open_child_database", opened
        ):
            result = _run_with_stubs(FlowRunStubs(group_context=make_group_context()))
        assert result["status"] == "COMPLETED"
        opened.assert_awaited_once()

    def test_deep_no_gc(self):
        """No teamspace: the child stops the run, and it ends FAILED saying why."""
        r = _run_with_stubs(FlowRunStubs())
        assert r["status"] == "FAILED"
        assert "no teamspace" in r["error"]

    def test_deep_flow_exc(self):
        r = _run_with_stubs(
            FlowRunStubs(
                group_context=make_group_context(), flow_error="flow_exec_fail"
            )
        )
        assert r["status"] == "FAILED"
        assert "flow_exec_fail" in r["error"]

    def test_deep_trace_init_exc(self):
        """A logs writer that cannot start costs the run its stored logs, not the
        run. It used to leave otel_provider unbound and fail the flow on an
        UnboundLocalError, against its own "continue" comment."""
        r = _run_with_stubs(
            FlowRunStubs(group_context=make_group_context(), writer_error=True)
        )
        assert r["status"] == "COMPLETED"

    def test_deep_bridge_exc(self):
        """A trace bridge that cannot register fails the run, not silently."""
        r = _run_with_stubs(
            FlowRunStubs(group_context=make_group_context(), bridge_error=True)
        )
        assert r["status"] == "FAILED"
        assert "bridge_fail" in r["error"]

    def test_deep_gc_without_a_primary_group_fails_the_run(self):
        """Fail-closed: a context naming no teamspace stops the run as FAILED."""
        gc = MagicMock(spec=[])
        gc.group_ids = ["fallback_gid"]
        gc.access_token = "tok"
        gc.group_email = "e@e.com"
        r = _run_with_stubs(FlowRunStubs(group_context=gc))
        assert r["status"] == "FAILED"
        assert "names no teamspace" in r["error"]


class TestDeepAsyncBranches:
    """run_flow_in_process on a real loop: tracing and MLflow branches."""

    def test_otel_general_error(self):
        """A tracer provider that cannot be built fails the run, naming the cause."""
        r = _run_with_stubs(
            FlowRunStubs(group_context=make_group_context(), tracer_error=True)
        )
        assert r["status"] == "FAILED"
        assert r["error"] == "otel fail"

    def test_mlflow_ready_with_exporter(self):
        """With MLflow tracing ready, the run attaches the exporter and completes."""
        stubs = FlowRunStubs(
            group_context=make_group_context(),
            workspace_config=MagicMock(),
            mlflow_result=_mlflow_setup_result(tracing_ready=True),
        )
        assert _run_with_stubs(stubs)["status"] == "COMPLETED"
        assert stubs.mlflow_result.otel_exporter_active is True

    def test_mlflow_init_error(self):
        """An unreadable workspace configuration leaves MLflow off; the run goes on."""
        from src.core.exceptions import KasalError

        stubs = FlowRunStubs(
            group_context=make_group_context(),
            workspace_config_error=KasalError(detail="workspace config unreadable"),
        )
        assert _run_with_stubs(stubs)["status"] == "COMPLETED"

    def test_inputs_logging(self):
        stubs = FlowRunStubs(
            group_context=make_group_context(),
            flow_inputs={"flow_id": "f1", "extra": "val"},
        )
        assert _run_with_stubs(stubs)["status"] == "COMPLETED"

    def test_flow_error_fails_the_run(self):
        """A flow that raises is FAILED, after MLflow is still flushed."""
        r = _run_with_stubs(
            FlowRunStubs(group_context=make_group_context(), flow_error="flow_fail")
        )
        assert r["status"] == "FAILED"

    def test_mlflow_warning_no_tracing(self):
        """An MLflow setup that reports an error, tracing not ready: the run goes on."""
        stubs = FlowRunStubs(
            group_context=make_group_context(),
            workspace_config=MagicMock(),
            mlflow_result=_mlflow_setup_result(
                tracing_ready=False, error="MLflow workspace not configured"
            ),
        )
        assert _run_with_stubs(stubs)["status"] == "COMPLETED"
        assert stubs.mlflow_result.otel_exporter_active is False

    def test_crewai_instrumentor_import_error_deep(self):
        """Without the optional CrewAI instrumentor the run still traces and completes."""
        stubs = FlowRunStubs(
            group_context=make_group_context(),
            missing_modules=(
                "openinference.instrumentation",
                "openinference.instrumentation.crewai",
            ),
        )
        assert _run_with_stubs(stubs)["status"] == "COMPLETED"

    def test_mlflow_otel_exporter_exception(self):
        """An MLflow exporter that cannot be attached fails the run, naming the cause."""
        stubs = FlowRunStubs(
            group_context=make_group_context(),
            workspace_config=MagicMock(),
            mlflow_result=_mlflow_setup_result(tracing_ready=True),
            span_processor_effects=[None, None, RuntimeError("exporter fail")],
        )
        r = _run_with_stubs(stubs)
        assert r["status"] == "FAILED"
        assert r["error"] == "exporter fail"

    def test_flow_error_mlflow_cleanup_error(self):
        """A flow error whose MLflow cleanup also fails is still FAILED."""
        stubs = FlowRunStubs(
            group_context=make_group_context(),
            flow_error="flow_fail",
            mlflow_cleanup_error=RuntimeError("mlflow cleanup fail"),
        )
        assert _run_with_stubs(stubs)["status"] == "FAILED"
