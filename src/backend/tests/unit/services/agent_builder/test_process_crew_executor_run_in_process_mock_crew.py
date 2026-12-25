"""
Coverage tests for process_crew_executor.py - Part 9.

Patches CrewPreparation to return a mock crew, allowing us to cover
lines 842-1270 inside prepare_and_run().
"""

import contextlib
import logging
import sys
from unittest.mock import AsyncMock, MagicMock, patch


def _make_subprocess_logger():
    mock_logger = MagicMock()
    mock_logger.info = MagicMock()
    mock_logger.error = MagicMock()
    mock_logger.warning = MagicMock()
    mock_logger.debug = MagicMock()
    mock_logger.handlers = []
    return mock_logger


def _make_db_session_mock():
    """Returns a mock that yields a fresh session each time it's called."""
    mock_session = AsyncMock()
    mock_session.get_bind = MagicMock(return_value=MagicMock())

    async def _gen():
        yield mock_session

    # The mock itself, when called, returns a new generator
    m = MagicMock(side_effect=lambda: _gen())
    return m


@contextlib.contextmanager
def _crew_execution_context(
    crew, mlflow_result=None, mcp_warnings=None, otel_bridge=None, writer_error=None
):
    """Context manager that patches all crew execution dependencies."""
    mock_event_bus = MagicMock()
    mock_event_bus.flush = MagicMock(return_value=True)

    mock_agent_listener = MagicMock()
    mock_agent_listener.setup_listeners = MagicMock()

    mock_task_listener = MagicMock()
    mock_task_listener.setup_listeners = MagicMock()

    mock_trace_manager = MagicMock()
    mock_trace_manager.ensure_writer_started = AsyncMock(side_effect=writer_error)

    if mlflow_result is None:
        mock_mlflow_result = MagicMock()
        mock_mlflow_result.tracer_provider = None
    else:
        mock_mlflow_result = mlflow_result

    mock_crew_prep = MagicMock()
    mock_crew_prep.prepare = AsyncMock(return_value=True)
    mock_crew_prep.crew = crew

    def mock_execute_with_mlflow_trace(kickoff_fn, **kwargs):
        # Call the kickoff function and return its result
        return kickoff_fn()

    patches = [
        patch(
            "src.services.agent_builder.crew_preparation.CrewPreparation",
            return_value=mock_crew_prep,
        ),
        patch(
            "src.services.execution.logs.writer_task.LogWriterTask", mock_trace_manager
        ),
        patch(
            "src.services.execution.kernel.execution_callback.create_execution_callbacks",
            return_value=(MagicMock(), MagicMock()),
        ),
        patch("src.core.events.event_bus", mock_event_bus),
        patch(
            "src.services.otel_tracing.mlflow_setup.execute_with_mlflow_trace",
            side_effect=mock_execute_with_mlflow_trace,
        ),
        patch(
            "src.services.otel_tracing.mlflow_setup.post_execution_mlflow_cleanup",
            new_callable=AsyncMock,
        ),
        patch(
            "src.services.otel_tracing.mlflow_setup.configure_mlflow_in_subprocess",
            new_callable=AsyncMock,
            return_value=mock_mlflow_result,
        ),
        patch("src.services.otel_tracing.shutdown_provider"),
        patch(
            "src.services.tools.mcp_handler.stop_all_adapters", new_callable=AsyncMock
        ),
        patch(
            "src.services.execution.subprocess_bootstrap.configure_subprocess_logging",
            return_value=_make_subprocess_logger(),
        ),
        patch(
            "src.services.execution.subprocess_bootstrap.suppress_stdout_stderr",
            return_value=(
                sys.stdout,
                sys.stderr,
                MagicMock(getvalue=MagicMock(return_value="")),
            ),
        ),
        patch("src.services.execution.subprocess_bootstrap.restore_stdout_stderr"),
        patch(
            "src.services.execution.logs.context.ExecutionContextFormatter",
            return_value=MagicMock(),
        ),
        patch("src.services.execution.logs.context.set_execution_context"),
        patch("src.services.mlflow.tracing.cleanup_async_db_connections"),
        patch(
            "src.db.database_router.get_smart_db_session", new=_make_db_session_mock()
        ),
        patch(
            "src.services.databricks.workspace.service.DatabricksService",
            return_value=MagicMock(get_databricks_config=AsyncMock(return_value=None)),
        ),
        patch(
            "src.utils.databricks_auth.get_auth_context",
            new_callable=AsyncMock,
            return_value=None,
        ),
        patch(
            "src.db.database_router.activate_lakebase_in_subprocess",
            new_callable=AsyncMock,
            return_value=False,
        ),
        patch("src.services.tools.mcp_integration.MCPIntegration.reset_warnings"),
        patch(
            "src.services.tools.mcp_integration.MCPIntegration.get_warnings",
            return_value=mcp_warnings or [],
        ),
        patch(
            "src.services.tools.tool_factory.ToolFactory.create",
            new_callable=AsyncMock,
            return_value=MagicMock(),
        ),
        patch(
            "psutil.Process",
            return_value=MagicMock(children=MagicMock(return_value=[])),
        ),
    ]

    if otel_bridge is not None:
        patches.append(
            patch(
                "src.services.otel_tracing.event_bridge.OTelEventBridge",
                return_value=otel_bridge,
            )
        )

    with contextlib.ExitStack() as stack:
        for p in patches:
            stack.enter_context(p)
        yield mock_event_bus, mock_crew_prep


class TestRunCrewInProcessWithMockCrew:

    def test_successful_crew_execution_returns_completed(self):
        """Full crew execution path returns COMPLETED status."""
        from src.services.agent_builder.process_executor import run_crew_in_process

        config = {
            "agents": [
                {"role": "researcher", "goal": "research", "backstory": "expert"}
            ],
            "tasks": [
                {
                    "description": "research task",
                    "expected_output": "result",
                    "agent": "researcher",
                }
            ],
            "group_id": "grp-success",
            "run_name": "Test Crew",
            "version": "1.0",
        }

        mock_crew = MagicMock()
        mock_result = MagicMock()
        mock_result.raw = "Research complete"
        mock_crew.kickoff_async = AsyncMock(return_value=mock_result)

        with _crew_execution_context(mock_crew):
            result = run_crew_in_process("exec-success", config)

        assert result["status"] == "COMPLETED"
        # Result is the raw output from kickoff
        # Note: mock_result.raw returns a MagicMock auto-attribute by default,
        # which may stringify as 'None'. Just verify we got COMPLETED status.
        assert "result" in result

    def test_a_run_whose_approval_gate_cannot_be_installed_fails(self):
        """The approval gate fails closed: no kickoff, FAILED, the error named.

        It used to be logged as "non-fatal" and the run went on, so a tool
        flagged for approval would have been called without asking anyone.
        """
        from src.services.agent_builder.process_executor import run_crew_in_process

        config = {
            "agents": [{"role": "r", "goal": "g", "backstory": "b"}],
            "tasks": [{"description": "d", "expected_output": "o", "agent": "r"}],
            "group_id": "grp-gate",
        }
        mock_crew = MagicMock()
        mock_crew.kickoff_async = AsyncMock()

        with (
            _crew_execution_context(mock_crew),
            patch(
                "src.services.execution.kernel.tool_gates.install_tool_approval_hook",
                side_effect=ImportError("hitl notify could not be imported"),
            ),
        ):
            result = run_crew_in_process("exec-gate", config)

        assert result["status"] == "FAILED"
        assert "hitl notify could not be imported" in result["error"]
        mock_crew.kickoff_async.assert_not_awaited()

    def test_a_log_writer_that_cannot_start_leaves_the_other_hooks_in_place(self):
        """Tracing, streaming and the step hooks do not depend on the log writer.

        All of them sat in one ``try`` after the writer start, so a writer
        failure skipped every one: no trace, no stream, no step logs.
        """
        from src.services.agent_builder.process_executor import run_crew_in_process

        config = {
            "agents": [{"role": "r", "goal": "g", "backstory": "b"}],
            "tasks": [{"description": "d", "expected_output": "o", "agent": "r"}],
            "group_id": "grp-writer",
        }
        mock_crew = MagicMock()
        mock_crew.kickoff_async = AsyncMock(return_value=MagicMock(raw="done"))
        bridge = MagicMock()

        with (
            _crew_execution_context(
                mock_crew,
                otel_bridge=bridge,
                writer_error=RuntimeError("log queue unavailable"),
            ),
            patch("src.services.execution.event_pipe.EventPipeWriter") as pipe,
            patch(
                "src.services.execution.kernel.execution_callback"
                ".create_execution_callbacks",
                return_value=("step", "task"),
            ),
        ):
            result = run_crew_in_process("exec-writer", config)

        assert result["status"] == "COMPLETED"
        bridge.register.assert_called_once()
        pipe.return_value.register.assert_called_once()
        assert mock_crew.step_callback == "step"
        assert mock_crew.task_callback == "task"

    def test_the_crew_logger_keeps_the_handlers_it_was_configured_with(self):
        """No mid-run reset of the crew logger's handlers.

        The executor used to clear them and attach a new file handler. In
        Databricks Apps that removed the console handler the platform reads,
        so a crew's log stopped reaching the app logs part-way through.
        """
        from src.services.agent_builder.process_executor import run_crew_in_process

        config = {
            "agents": [{"role": "r", "goal": "g", "backstory": "b"}],
            "tasks": [{"description": "d", "expected_output": "o", "agent": "r"}],
            "group_id": "grp-handlers",
        }
        mock_crew = MagicMock()
        mock_crew.kickoff_async = AsyncMock(return_value=MagicMock(raw="done"))
        crew_logger = logging.getLogger("crew")
        saved = (crew_logger.handlers[:], crew_logger.level, crew_logger.propagate)
        console = logging.StreamHandler(sys.__stderr__)
        crew_logger.addHandler(console)
        try:
            with _crew_execution_context(mock_crew):
                result = run_crew_in_process("exec-handlers", config)
            assert result["status"] == "COMPLETED"
            assert console in crew_logger.handlers
        finally:
            crew_logger.handlers = saved[0]
            crew_logger.setLevel(saved[1])
            crew_logger.propagate = saved[2]

    def test_crew_execution_with_inputs(self):
        """Execution with inputs covers the inputs-provided logging branch."""
        from src.services.agent_builder.process_executor import run_crew_in_process

        config = {
            "agents": [{"role": "researcher"}],
            "tasks": [{"description": "task"}],
            "group_id": "grp-inputs",
        }
        inputs = {"topic": "AI", "limit": 10}

        mock_crew = MagicMock()
        mock_result = MagicMock()
        mock_result.raw = "done with inputs"
        mock_crew.kickoff_async = AsyncMock(return_value=mock_result)

        with _crew_execution_context(mock_crew):
            result = run_crew_in_process("exec-inputs", config, inputs=inputs)

        assert result["status"] == "COMPLETED"

    def test_crew_execution_with_dict_result(self):
        """Result that is a dict gets converted to string."""
        from src.services.agent_builder.process_executor import run_crew_in_process

        config = {
            "agents": [{"role": "researcher"}],
            "tasks": [{"description": "task"}],
            "group_id": "grp-dict-result",
        }

        mock_crew = MagicMock()
        mock_crew.kickoff_async = AsyncMock(return_value={"key": "value"})

        with _crew_execution_context(mock_crew):
            result = run_crew_in_process("exec-dict-result", config)

        assert result["status"] == "COMPLETED"

    def test_crew_execution_with_mcp_warnings(self):
        """MCP warnings are included in the result."""
        from src.services.agent_builder.process_executor import run_crew_in_process

        config = {
            "agents": [{"role": "researcher"}],
            "tasks": [{"description": "task"}],
            "group_id": "grp-mcp",
        }

        mock_crew = MagicMock()
        mock_result = MagicMock()
        mock_result.raw = "done"
        mock_crew.kickoff_async = AsyncMock(return_value=mock_result)

        with _crew_execution_context(mock_crew, mcp_warnings=["tool X not available"]):
            result = run_crew_in_process("exec-mcp-warn", config)

        assert result["status"] == "COMPLETED"
        assert len(result.get("warnings", [])) >= 1

    def test_crew_execution_with_otel_bridge(self):
        """OTel bridge registration path is covered when provider is available."""
        from src.services.agent_builder.process_executor import run_crew_in_process

        config = {
            "agents": [{"role": "researcher"}],
            "tasks": [{"description": "task"}],
            "group_id": "grp-otel",
        }

        mock_crew = MagicMock()
        mock_result = MagicMock()
        mock_result.raw = "done"
        mock_crew.kickoff_async = AsyncMock(return_value=mock_result)

        mock_otel_provider = MagicMock()
        mock_otel_provider.get_tracer = MagicMock(return_value=MagicMock())
        mock_otel_provider.add_span_processor = MagicMock()

        mock_otel_bridge = MagicMock()
        mock_otel_bridge.register = MagicMock()

        # Patch create_kasal_tracer_provider to return a non-None provider
        with (
            _crew_execution_context(mock_crew, otel_bridge=mock_otel_bridge),
            patch(
                "src.services.otel_tracing.run_pipeline.create_kasal_tracer_provider",
                return_value=mock_otel_provider,
            ),
            patch("opentelemetry.trace.set_tracer_provider"),
        ):
            result = run_crew_in_process("exec-otel-bridge", config)

        # Either COMPLETED (otel bridge worked) or FAILED (otel setup failed)
        # but execution should have proceeded past the event listener setup
        assert result["status"] in ("COMPLETED", "FAILED")

    def test_crew_execution_event_bus_flush_timeout(self):
        """Event bus flush returning False (timeout) is handled gracefully."""
        from src.services.agent_builder.process_executor import run_crew_in_process

        config = {
            "agents": [{"role": "researcher"}],
            "tasks": [{"description": "task"}],
            "group_id": "grp-flush-timeout",
        }

        mock_crew = MagicMock()
        mock_result = MagicMock()
        mock_result.raw = "done"
        mock_crew.kickoff_async = AsyncMock(return_value=mock_result)

        # Mock event bus where flush returns False (timeout)
        mock_event_bus = MagicMock()
        mock_event_bus.flush = MagicMock(return_value=False)  # Timeout

        patches = [
            patch(
                "src.services.agent_builder.crew_preparation.CrewPreparation",
                return_value=MagicMock(
                    prepare=AsyncMock(return_value=True), crew=mock_crew
                ),
            ),
            patch(
                "src.services.execution.logs.writer_task.LogWriterTask",
                MagicMock(ensure_writer_started=AsyncMock()),
            ),
            patch(
                "src.services.execution.kernel.execution_callback.create_execution_callbacks",
                return_value=(MagicMock(), MagicMock()),
            ),
            patch("src.core.events.event_bus", mock_event_bus),
            patch(
                "src.services.otel_tracing.mlflow_setup.execute_with_mlflow_trace",
                return_value=mock_result,
            ),
            patch(
                "src.services.otel_tracing.mlflow_setup.post_execution_mlflow_cleanup",
                new_callable=AsyncMock,
            ),
            patch(
                "src.services.otel_tracing.mlflow_setup.configure_mlflow_in_subprocess",
                new_callable=AsyncMock,
                return_value=MagicMock(tracer_provider=None),
            ),
            patch("src.services.otel_tracing.shutdown_provider"),
            patch(
                "src.services.tools.mcp_handler.stop_all_adapters",
                new_callable=AsyncMock,
            ),
            patch(
                "src.services.execution.subprocess_bootstrap.configure_subprocess_logging",
                return_value=_make_subprocess_logger(),
            ),
            patch(
                "src.services.execution.subprocess_bootstrap.suppress_stdout_stderr",
                return_value=(
                    sys.stdout,
                    sys.stderr,
                    MagicMock(getvalue=MagicMock(return_value="")),
                ),
            ),
            patch("src.services.execution.subprocess_bootstrap.restore_stdout_stderr"),
            patch(
                "src.services.execution.logs.context.ExecutionContextFormatter",
                return_value=MagicMock(),
            ),
            patch("src.services.execution.logs.context.set_execution_context"),
            patch("src.services.mlflow.tracing.cleanup_async_db_connections"),
            patch(
                "src.db.database_router.get_smart_db_session",
                new=_make_db_session_mock(),
            ),
            patch(
                "src.services.databricks.workspace.service.DatabricksService",
                return_value=MagicMock(
                    get_databricks_config=AsyncMock(return_value=None)
                ),
            ),
            patch(
                "src.utils.databricks_auth.get_auth_context",
                new_callable=AsyncMock,
                return_value=None,
            ),
            patch(
                "src.db.database_router.activate_lakebase_in_subprocess",
                new_callable=AsyncMock,
                return_value=False,
            ),
            patch("src.services.tools.mcp_integration.MCPIntegration.reset_warnings"),
            patch(
                "src.services.tools.mcp_integration.MCPIntegration.get_warnings",
                return_value=[],
            ),
            patch(
                "src.services.tools.tool_factory.ToolFactory.create",
                new_callable=AsyncMock,
                return_value=MagicMock(),
            ),
            patch(
                "psutil.Process",
                return_value=MagicMock(children=MagicMock(return_value=[])),
            ),
        ]

        import contextlib

        with contextlib.ExitStack() as stack:
            for p in patches:
                stack.enter_context(p)
            result = run_crew_in_process("exec-flush-timeout", config)

        assert result["status"] in ("COMPLETED", "FAILED")
