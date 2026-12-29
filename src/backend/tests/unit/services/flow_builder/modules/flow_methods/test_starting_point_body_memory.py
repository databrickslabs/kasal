"""Starting-point crew method body: crew memory, embedder and trace context."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.flow_builder.modules.flow_methods import FlowMethodFactory
from tests.unit.helpers.harness_double import patch_build

from .support import make_create_callbacks, make_flow_instance, make_task


class TestStartingPointBodyMemory:
    """Starting-point crew body: crew memory switches, embedder setup and trace context on tools and memory."""

    @pytest.mark.asyncio
    async def test_crew_memory_all_disabled(self):
        """Covers lines 264-266: all agents have memory disabled → crew_memory=False."""
        task = make_task(has_kasal_memory_disabled=True)
        crew_data = MagicMock()
        crew_data.memory = None  # Not explicitly set
        crew_data.process = None
        crew_data.verbose = None
        crew_data.planning = False
        crew_data.reasoning = False

        method = FlowMethodFactory.create_starting_point_crew_method(
            method_name="starting_point_0",
            task_list=[task],
            crew_name="Test Crew",
            callbacks={"job_id": "job-2"},
            group_context=None,
            create_execution_callbacks=make_create_callbacks(),
            crew_data=crew_data,
        )

        mock_flow = make_flow_instance()

        with (
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "crew"
            ) as MockCrew,
            patch(
                "src.services.flow_builder.modules.flow_crew_run.asyncio.wait_for"
            ) as mock_wait,
        ):
            crew_inst = MagicMock()
            crew_kwargs_captured = {}

            def capture_kwargs(**kwargs):
                crew_kwargs_captured.update(kwargs)
                return crew_inst

            MockCrew.side_effect = capture_kwargs
            mock_result = MagicMock()
            mock_result.raw = "result"
            mock_wait.return_value = mock_result

            inner = method._meth
            await inner(mock_flow)

        assert crew_kwargs_captured.get("memory") is False

    @pytest.mark.asyncio
    async def test_crew_memory_explicitly_false(self):
        """Covers line 268-270: crew config explicitly sets memory=False."""
        task = make_task()
        crew_data = MagicMock()
        crew_data.memory = False
        crew_data.process = None
        crew_data.verbose = None
        crew_data.planning = False
        crew_data.reasoning = False

        method = FlowMethodFactory.create_starting_point_crew_method(
            method_name="starting_point_0",
            task_list=[task],
            crew_name="Test Crew",
            callbacks={"job_id": "job-3"},
            group_context=None,
            create_execution_callbacks=make_create_callbacks(),
            crew_data=crew_data,
        )

        mock_flow = make_flow_instance()

        with (
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "crew"
            ) as MockCrew,
            patch(
                "src.services.flow_builder.modules.flow_crew_run.asyncio.wait_for"
            ) as mock_wait,
        ):
            crew_kwargs_captured = {}

            def capture_kwargs(**kwargs):
                crew_kwargs_captured.update(kwargs)
                return MagicMock()

            MockCrew.side_effect = capture_kwargs
            mock_result = MagicMock()
            mock_result.raw = "res"
            mock_wait.return_value = mock_result

            inner = method._meth
            await inner(mock_flow)

        assert crew_kwargs_captured.get("memory") is False

    @pytest.mark.asyncio
    async def test_crew_memory_from_config_true(self):
        """Covers line 270-272: crew config sets memory=True with at least one enabled agent."""
        # One agent enabled, one disabled - not all disabled, so crew_config=True branch
        task1 = make_task(has_kasal_memory_disabled=False)  # enabled
        task2 = make_task(role="Agent2", has_kasal_memory_disabled=True)  # disabled
        crew_data = MagicMock()
        crew_data.memory = True
        crew_data.process = None
        crew_data.verbose = None
        crew_data.planning = False
        crew_data.reasoning = False

        method = FlowMethodFactory.create_starting_point_crew_method(
            method_name="starting_point_0",
            task_list=[task1, task2],
            crew_name="Test Crew",
            callbacks={"job_id": "job-4"},
            group_context=None,
            create_execution_callbacks=make_create_callbacks(),
            crew_data=crew_data,
        )

        mock_flow = make_flow_instance()

        with (
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "crew"
            ) as MockCrew,
            patch(
                "src.services.flow_builder.modules.flow_crew_run.asyncio.wait_for"
            ) as mock_wait,
        ):
            crew_kwargs_captured = {}

            def capture_kwargs(**kwargs):
                crew_kwargs_captured.update(kwargs)
                return MagicMock()

            MockCrew.side_effect = capture_kwargs
            mock_result = MagicMock()
            mock_result.raw = "res"
            mock_wait.return_value = mock_result

            inner = method._meth
            await inner(mock_flow)

        # crew_memory_from_config=True with one enabled agent → memory wiring runs.
        # configure_flow_crew_memory now PROCESSES memory into a configured Memory
        # (or a graceful False) instead of leaving the bare True that made CrewAI
        # build its own ChromaDB+OpenAI Memory and fail with CHROMA_OPENAI_API_KEY.
        assert crew_kwargs_captured.get("memory") is not True

    @pytest.mark.asyncio
    async def test_embedder_configured_for_memory(self):
        """Covers lines 339-353: embedder configured when crew_memory is True."""
        task = make_task()
        crew_data = MagicMock()
        crew_data.memory = True
        crew_data.process = None
        crew_data.verbose = None
        crew_data.planning = False
        crew_data.reasoning = False

        method = FlowMethodFactory.create_starting_point_crew_method(
            method_name="starting_point_0",
            task_list=[task],
            crew_name="Test Crew",
            callbacks={"job_id": "job-emb"},
            group_context=None,
            create_execution_callbacks=make_create_callbacks(),
            crew_data=crew_data,
            group_id="g1",
        )

        mock_flow = make_flow_instance()

        with (
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "crew"
            ) as MockCrew,
            patch(
                "src.services.flow_builder.modules.flow_crew_run.asyncio.wait_for"
            ) as mock_wait,
            patch(
                "src.services.execution.config.embedder_config_builder.EmbedderConfigBuilder"
            ) as MockEmb,
        ):
            mock_builder = MagicMock()
            mock_builder.configure_embedder = AsyncMock(
                return_value=(
                    {"memory": True, "embedder": {"provider": "test"}},
                    None,
                    None,
                )
            )
            MockEmb.return_value = mock_builder

            crew_inst = MagicMock()
            MockCrew.return_value = crew_inst
            mock_result = MagicMock()
            mock_result.raw = "res"
            mock_wait.return_value = mock_result

            inner = method._meth
            await inner(mock_flow)

        # Should have called the embedder builder
        assert mock_builder.configure_embedder.called

    @pytest.mark.asyncio
    async def test_embedder_config_fails_continues(self):
        """Covers lines 350-353: embedder config fails, continues."""
        task = make_task()
        crew_data = MagicMock()
        crew_data.memory = True
        crew_data.process = None
        crew_data.verbose = None
        crew_data.planning = False
        crew_data.reasoning = False

        method = FlowMethodFactory.create_starting_point_crew_method(
            method_name="starting_point_0",
            task_list=[task],
            crew_name="Test Crew",
            callbacks={},
            group_context=None,
            create_execution_callbacks=make_create_callbacks(),
            crew_data=crew_data,
        )

        mock_flow = make_flow_instance()

        with (
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "crew"
            ) as MockCrew,
            patch(
                "src.services.flow_builder.modules.flow_crew_run.asyncio.wait_for"
            ) as mock_wait,
            patch(
                "src.services.execution.config.embedder_config_builder.EmbedderConfigBuilder",
                side_effect=ImportError("no embedder"),
            ),
        ):
            crew_inst = MagicMock()
            MockCrew.return_value = crew_inst
            mock_result = MagicMock()
            mock_result.raw = "res"
            mock_wait.return_value = mock_result

            inner = method._meth
            result = await inner(mock_flow)

        # Should still work even if embedder fails
        assert result == "res"

    @pytest.mark.asyncio
    async def test_attaches_trace_context_to_tools_and_memory(self):
        """Flow crews attach execution trace context (parity with the crew path)
        so tool/memory traces carry job_id + group attribution."""
        task = make_task()
        crew_data = MagicMock()
        crew_data.memory = False  # skip memory wiring → isolate the trace attach
        crew_data.process = None
        crew_data.verbose = None
        crew_data.planning = False
        crew_data.reasoning = False

        method = FlowMethodFactory.create_starting_point_crew_method(
            method_name="starting_point_0",
            task_list=[task],
            crew_name="Test Crew",
            callbacks={"job_id": "job-trace-1"},
            group_context=None,
            create_execution_callbacks=make_create_callbacks(),
            crew_data=crew_data,
        )
        mock_flow = make_flow_instance()

        with (
            patch_build(
                "src.services.flow_builder.modules.flow_methods", "crew"
            ) as MockCrew,
            patch(
                "src.services.flow_builder.modules.flow_crew_run.asyncio.wait_for"
            ) as mock_wait,
            patch(
                "src.services.execution.kernel.trace_context.attach_execution_trace_context"
            ) as mock_attach,
        ):
            MockCrew.return_value = MagicMock()
            mock_result = MagicMock()
            mock_result.raw = "res"
            mock_wait.return_value = mock_result

            await method._meth(mock_flow)

        # Flow delegates to the shared common entry point (the SAME one the crew
        # path uses), passing the crew + crew_kwargs and the group/job for attribution.
        mock_attach.assert_called_once()
        args, kwargs = mock_attach.call_args
        assert args[0] is MockCrew.return_value
        assert "group_id" in kwargs and "job_id" in kwargs
