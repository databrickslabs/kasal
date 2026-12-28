"""dispatch under MLflow tracing, and its edge cases."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.schemas.dispatcher import DispatcherRequest
from src.services.chat.dispatcher import DispatcherService

from .support import BareTrace, build, make_group_context


class TestDispatchWithMlflow:
    @pytest.mark.asyncio
    async def test_mlflow_trace_inputs_set(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=True)
        svc.detect_intent = AsyncMock(
            return_value={
                "intent": "unknown",
                "confidence": 0.5,
                "extracted_info": {},
                "suggested_prompt": "hello",
                "suggested_tools": [],
            }
        )
        svc._log_llm_interaction = AsyncMock()

        mock_trace = MagicMock()
        mock_trace.set_inputs = MagicMock()
        mock_trace.set_outputs = MagicMock()
        mock_trace.__enter__ = MagicMock(return_value=mock_trace)
        mock_trace.__exit__ = MagicMock(return_value=False)

        with patch.dict(
            "sys.modules",
            {
                "src.services.mlflow.tracing": MagicMock(
                    start_root_trace=MagicMock(return_value=mock_trace),
                    get_last_active_trace_id=MagicMock(return_value="trace-123"),
                )
            },
        ):
            request = DispatcherRequest(message="hello", model="m")
            result = await svc.dispatch(request)

        assert result["dispatcher"]["intent"] == "unknown"
        mock_trace.set_inputs.assert_called_once()
        mock_trace.set_outputs.assert_called_once()

    @pytest.mark.asyncio
    async def test_mlflow_trace_start_failure_falls_back(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=True)
        svc.detect_intent = AsyncMock(
            return_value={
                "intent": "unknown",
                "confidence": 0.5,
                "extracted_info": {},
                "suggested_prompt": "hello",
                "suggested_tools": [],
            }
        )
        svc._log_llm_interaction = AsyncMock()

        with patch.dict(
            "sys.modules",
            {
                "src.services.mlflow.tracing": MagicMock(
                    start_root_trace=MagicMock(side_effect=RuntimeError("trace fail")),
                    get_last_active_trace_id=MagicMock(return_value=None),
                )
            },
        ):
            request = DispatcherRequest(message="hello", model="m")
            result = await svc.dispatch(request)

        assert result is not None

    @pytest.mark.asyncio
    async def test_dispatch_crew_with_generation_result_dict(self):
        """Verify trace outputs include generation_summary for dict results."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=True)
        svc.detect_intent = AsyncMock(
            return_value={
                "intent": "execute_crew",
                "confidence": 0.95,
                "extracted_info": {},
                "suggested_prompt": "execute",
                "suggested_tools": [],
            }
        )
        svc._log_llm_interaction = AsyncMock()

        mock_trace = MagicMock()
        mock_trace.set_inputs = MagicMock()
        mock_trace.set_outputs = MagicMock()
        mock_trace.__enter__ = MagicMock(return_value=mock_trace)
        mock_trace.__exit__ = MagicMock(return_value=False)

        with patch.dict(
            "sys.modules",
            {
                "src.services.mlflow.tracing": MagicMock(
                    start_root_trace=MagicMock(return_value=mock_trace),
                    get_last_active_trace_id=MagicMock(return_value=None),
                )
            },
        ):
            request = DispatcherRequest(message="ec", model="m")
            await svc.dispatch(request)

        outputs_arg = mock_trace.set_outputs.call_args[0][0]
        assert "generation_summary" in outputs_arg
        assert outputs_arg["generation_summary"]["type"] == "execute_crew"

    @pytest.mark.asyncio
    async def test_mlflow_trace_set_inputs_exception_handled(self):
        """If set_inputs raises, dispatch should still complete."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=True)
        svc.detect_intent = AsyncMock(
            return_value={
                "intent": "unknown",
                "confidence": 0.5,
                "extracted_info": {},
                "suggested_prompt": "hello",
                "suggested_tools": [],
            }
        )
        svc._log_llm_interaction = AsyncMock()

        mock_trace = MagicMock()
        mock_trace.set_inputs = MagicMock(side_effect=RuntimeError("inputs fail"))
        mock_trace.set_outputs = MagicMock()
        mock_trace.__enter__ = MagicMock(return_value=mock_trace)
        mock_trace.__exit__ = MagicMock(return_value=False)

        with patch.dict(
            "sys.modules",
            {
                "src.services.mlflow.tracing": MagicMock(
                    start_root_trace=MagicMock(return_value=mock_trace),
                    get_last_active_trace_id=MagicMock(return_value=None),
                )
            },
        ):
            request = DispatcherRequest(message="hello", model="m")
            result = await svc.dispatch(request)

        assert result is not None

    @pytest.mark.asyncio
    async def test_mlflow_trace_set_outputs_exception_handled(self):
        """If set_outputs raises, dispatch should still return the result."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=True)
        svc.detect_intent = AsyncMock(
            return_value={
                "intent": "unknown",
                "confidence": 0.5,
                "extracted_info": {},
                "suggested_prompt": "hello",
                "suggested_tools": [],
            }
        )
        svc._log_llm_interaction = AsyncMock()

        mock_trace = MagicMock()
        mock_trace.set_inputs = MagicMock()
        mock_trace.set_outputs = MagicMock(side_effect=RuntimeError("outputs fail"))
        mock_trace.__enter__ = MagicMock(return_value=mock_trace)
        mock_trace.__exit__ = MagicMock(return_value=False)

        with patch.dict(
            "sys.modules",
            {
                "src.services.mlflow.tracing": MagicMock(
                    start_root_trace=MagicMock(return_value=mock_trace),
                    get_last_active_trace_id=MagicMock(return_value=None),
                )
            },
        ):
            request = DispatcherRequest(message="hello", model="m")
            result = await svc.dispatch(request)

        assert result is not None
        assert "dispatcher" in result

    @pytest.mark.asyncio
    async def test_mlflow_trace_none_root_trace(self):
        """When trace_ctx returns None (nullcontext), no set_inputs/set_outputs called."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=True)
        svc.detect_intent = AsyncMock(
            return_value={
                "intent": "unknown",
                "confidence": 0.5,
                "extracted_info": {},
                "suggested_prompt": "hello",
                "suggested_tools": [],
            }
        )
        svc._log_llm_interaction = AsyncMock()

        with patch.dict(
            "sys.modules",
            {
                "src.services.mlflow.tracing": MagicMock(
                    start_root_trace=MagicMock(side_effect=RuntimeError("fail")),
                    get_last_active_trace_id=MagicMock(
                        side_effect=RuntimeError("fail")
                    ),
                )
            },
        ):
            request = DispatcherRequest(message="hello", model="m")
            result = await svc.dispatch(request)

        assert result is not None

    @pytest.mark.asyncio
    async def test_mlflow_get_last_active_trace_id_exception_handled(self):
        """If get_last_active_trace_id raises, dispatch continues."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=True)
        svc.detect_intent = AsyncMock(
            return_value={
                "intent": "unknown",
                "confidence": 0.5,
                "extracted_info": {},
                "suggested_prompt": "hello",
                "suggested_tools": [],
            }
        )
        svc._log_llm_interaction = AsyncMock()

        mock_trace = MagicMock()
        mock_trace.set_inputs = MagicMock()
        mock_trace.set_outputs = MagicMock()
        mock_trace.__enter__ = MagicMock(return_value=mock_trace)
        mock_trace.__exit__ = MagicMock(return_value=False)

        with patch.dict(
            "sys.modules",
            {
                "src.services.mlflow.tracing": MagicMock(
                    start_root_trace=MagicMock(return_value=mock_trace),
                    get_last_active_trace_id=MagicMock(
                        side_effect=RuntimeError("trace id fail")
                    ),
                )
            },
        ):
            request = DispatcherRequest(message="hello", model="m")
            result = await svc.dispatch(request)

        assert result is not None

    @pytest.mark.asyncio
    async def test_mlflow_trace_no_generation_result(self):
        """Trace outputs should be set even for unknown intent."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=True)
        svc.detect_intent = AsyncMock(
            return_value={
                "intent": "unknown",
                "confidence": 0.5,
                "extracted_info": {},
                "suggested_prompt": "hello",
                "suggested_tools": [],
            }
        )
        svc._log_llm_interaction = AsyncMock()

        mock_trace = MagicMock()
        mock_trace.set_inputs = MagicMock()
        mock_trace.set_outputs = MagicMock()
        mock_trace.__enter__ = MagicMock(return_value=mock_trace)
        mock_trace.__exit__ = MagicMock(return_value=False)

        with patch.dict(
            "sys.modules",
            {
                "src.services.mlflow.tracing": MagicMock(
                    start_root_trace=MagicMock(return_value=mock_trace),
                    get_last_active_trace_id=MagicMock(return_value=None),
                )
            },
        ):
            request = DispatcherRequest(message="hello", model="m")
            await svc.dispatch(request)

        mock_trace.set_outputs.assert_called_once()

    @pytest.mark.asyncio
    async def test_mlflow_trace_without_set_inputs_attr(self):
        """Trace object without set_inputs attr should not fail."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=True)
        svc.detect_intent = AsyncMock(
            return_value={
                "intent": "unknown",
                "confidence": 0.5,
                "extracted_info": {},
                "suggested_prompt": "hello",
                "suggested_tools": [],
            }
        )
        svc._log_llm_interaction = AsyncMock()

        bare_trace = BareTrace()

        with patch.dict(
            "sys.modules",
            {
                "src.services.mlflow.tracing": MagicMock(
                    start_root_trace=MagicMock(return_value=bare_trace),
                    get_last_active_trace_id=MagicMock(return_value=None),
                )
            },
        ):
            request = DispatcherRequest(message="hello", model="m")
            result = await svc.dispatch(request)

        assert result is not None


class TestEdgeCases:
    @pytest.mark.asyncio
    async def test_dispatch_with_no_group_context(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value={
                "intent": "unknown",
                "confidence": 0.3,
                "extracted_info": {},
                "suggested_prompt": "x",
                "suggested_tools": [],
            }
        )
        svc._log_llm_interaction = AsyncMock()

        request = DispatcherRequest(message="x", model="m")
        result = await svc.dispatch(request, group_context=None)

        assert result is not None

    def test_semantic_analysis_with_special_characters(self):
        svc = build(DispatcherService)
        result = svc._analyze_message_semantics("find @user's data & analyze it!!!")
        assert "find" in result["task_actions"]
        assert "analyze" in result["task_actions"]

    def test_semantic_analysis_with_unicode(self):
        svc = build(DispatcherService)
        result = svc._analyze_message_semantics("find the best cafe in Zurich")
        assert "find" in result["task_actions"]

    def test_semantic_analysis_case_insensitive(self):
        svc = build(DispatcherService)
        result = svc._analyze_message_semantics("FIND THE BEST FLIGHT")
        assert "find" in result["task_actions"]

    def test_semantic_analysis_no_words(self):
        svc = build(DispatcherService)
        result = svc._analyze_message_semantics("!!! ???")
        # Crew-first: generate_crew has base score of 6 even with no words
        assert result["suggested_intent"] == "generate_crew"

    @pytest.mark.asyncio
    async def test_dispatch_request_with_empty_tools(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value={
                "intent": "generate_crew",
                "confidence": 0.9,
                "extracted_info": {},
                "suggested_prompt": "build a team",
                "suggested_tools": [],
            }
        )
        svc._log_llm_interaction = AsyncMock()
        svc.crew_service.create_crew_progressive = AsyncMock(return_value=None)

        def capture_create_task(coro):
            # The coroutine has already been constructed with the streaming request
            coro.close()  # Clean up the coroutine
            return MagicMock()

        request = DispatcherRequest(message="build a team", model="m", tools=[])
        with patch("asyncio.create_task", side_effect=capture_create_task):
            result = await svc.dispatch(request)

        gen = result["generation_result"]
        assert gen["type"] == "streaming"
        assert "generation_id" in gen

    @pytest.mark.asyncio
    async def test_dispatch_passes_group_context_to_agent(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value={
                "intent": "generate_agent",
                "confidence": 0.9,
                "extracted_info": {},
                "suggested_prompt": "make agent",
                "suggested_tools": [],
            }
        )
        svc._log_llm_interaction = AsyncMock()
        svc.agent_service.generate_agent = AsyncMock(return_value={})

        gc = make_group_context()
        request = DispatcherRequest(message="make agent", model="m")
        await svc.dispatch(request, group_context=gc)

        call_kwargs = svc.agent_service.generate_agent.call_args.kwargs
        assert call_kwargs["group_context"] is gc

    @pytest.mark.asyncio
    async def test_dispatch_passes_group_context_to_task(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value={
                "intent": "generate_task",
                "confidence": 0.9,
                "extracted_info": {},
                "suggested_prompt": "find data",
                "suggested_tools": [],
            }
        )
        svc._log_llm_interaction = AsyncMock()
        svc.task_service.generate_and_save_task = AsyncMock(return_value={})

        gc = make_group_context()
        request = DispatcherRequest(message="find data", model="m")
        await svc.dispatch(request, group_context=gc)

        call_args = svc.task_service.generate_and_save_task.call_args
        assert call_args[0][1] is gc

    @pytest.mark.asyncio
    async def test_dispatch_passes_group_context_to_crew(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value={
                "intent": "generate_crew",
                "confidence": 0.9,
                "extracted_info": {},
                "suggested_prompt": "build team",
                "suggested_tools": [],
            }
        )
        svc._log_llm_interaction = AsyncMock()
        svc.crew_service.create_crew_progressive = AsyncMock(return_value=None)

        def capture_create_task(coro):
            # create_crew_progressive was called with (streaming_req, group_context, generation_id)
            # We can verify through the mock's call_args instead
            coro.close()
            return MagicMock()

        gc = make_group_context()
        request = DispatcherRequest(message="build team", model="m")
        with patch("asyncio.create_task", side_effect=capture_create_task):
            await svc.dispatch(request, group_context=gc)

        # Verify create_crew_progressive was called with group_context
        call_args = svc.crew_service.create_crew_progressive.call_args
        assert call_args[0][1] is gc

    @pytest.mark.asyncio
    async def test_dispatch_passes_group_context_to_mlflow(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value={
                "intent": "unknown",
                "confidence": 0.5,
                "extracted_info": {},
                "suggested_prompt": "hello",
                "suggested_tools": [],
            }
        )
        svc._log_llm_interaction = AsyncMock()

        gc = make_group_context()
        request = DispatcherRequest(message="hello", model="m")
        await svc.dispatch(request, group_context=gc)

        svc._maybe_enable_mlflow_tracing.assert_awaited_once_with(gc)

    @pytest.mark.asyncio
    async def test_dispatch_passes_group_context_to_detect_intent(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value={
                "intent": "unknown",
                "confidence": 0.5,
                "extracted_info": {},
                "suggested_prompt": "hello",
                "suggested_tools": [],
            }
        )
        svc._log_llm_interaction = AsyncMock()

        gc = make_group_context()
        request = DispatcherRequest(message="hello", model="m")
        await svc.dispatch(request, group_context=gc)

        # Agent Builder honours the selected model for classification too.
        svc.detect_intent.assert_awaited_once_with(
            "hello",
            "m",
            gc,
            None,
            chat_mode=False,
            last_resort_model="m",
            # Source axis, defaulted off: this request did not ask to reuse, so
            # the ChatMode fast path stays closed and nothing routes.
            prefer_existing=False,
        )

    def test_semantic_analysis_returns_all_expected_keys(self):
        svc = build(DispatcherService)
        result = svc._analyze_message_semantics("find data")
        expected_keys = {
            "task_actions",
            "agent_keywords",
            "crew_keywords",
            "execute_keywords",
            "configure_keywords",
            "catalog_keywords",
            "has_multi_step",
            "has_explicit_agent",
            "has_explicit_task",
            "has_configure_structure",
            "intent_scores",
            "semantic_hints",
            "suggested_intent",
        }
        assert expected_keys.issubset(set(result.keys()))

    def test_semantic_analysis_intent_scores_has_crew(self):
        svc = build(DispatcherService)
        result = svc._analyze_message_semantics("hello")
        # Simplified semantics: only generate_crew in intent_scores
        assert "generate_crew" in result["intent_scores"]
        assert result["intent_scores"]["generate_crew"] == 1
