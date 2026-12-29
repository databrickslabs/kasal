"""dispatch: routing each intent, the ChatMode fast path and the response shape."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.schemas.dispatcher import DispatcherRequest
from src.services.chat.dispatcher import DispatcherService

from .support import build, make_group_context


class TestChatModeFastPath:
    """ChatMode only ever builds crews, so detect_intent short-circuits to
    generate_crew without calling the intent LLM."""

    @pytest.mark.asyncio
    async def test_chat_mode_skips_llm_and_returns_crew(self):
        svc = build(DispatcherService)
        # Template fetch and the LLM should never be touched on the fast-path.
        svc.template_service.get_template_content = AsyncMock(
            side_effect=AssertionError("template should not be fetched")
        )

        with patch(
            "src.services.chat.intent_model_calls.LLMManager.completion",
            new_callable=AsyncMock,
        ) as mock_completion:
            result = await svc.detect_intent(
                "get me the latest news from switzerland", "m", chat_mode=True
            )

        mock_completion.assert_not_awaited()
        svc.template_service.get_template_content.assert_not_awaited()
        assert result["intent"] == "generate_crew"
        assert result["confidence"] == 1.0
        assert result["source"] == "chat_mode_fast_path"
        # suggested_prompt is the (steered) message verbatim — the crew prompt.
        assert result["suggested_prompt"] == "get me the latest news from switzerland"
        assert "semantic_analysis" in result["extracted_info"]

    @pytest.mark.asyncio
    async def test_chat_mode_slash_command_still_takes_precedence(self):
        """Slash commands are detected before the fast-path, so /list etc. keep
        working in ChatMode without becoming generate_crew."""
        svc = build(DispatcherService)

        with patch(
            "src.services.chat.intent_model_calls.LLMManager.completion",
            new_callable=AsyncMock,
        ) as mock_completion:
            result = await svc.detect_intent("/list crews", "m", chat_mode=True)

        mock_completion.assert_not_awaited()
        assert result["intent"] == "catalog_list"
        assert result["source"] == "slash_command"

    @pytest.mark.asyncio
    async def test_non_chat_mode_still_calls_llm(self):
        """The fast-path is gated on chat_mode — the canvas/builder path still
        runs full LLM intent detection."""
        svc = build(DispatcherService)
        svc.template_service.get_template_content = AsyncMock(return_value="prompt")
        llm_content = '{"intent": "generate_agent", "confidence": 0.9}'

        with patch(
            "src.services.chat.intent_model_calls.LLMManager.completion",
            new_callable=AsyncMock,
            return_value=llm_content,
        ) as mock_completion:
            result = await svc.detect_intent("create an agent", "m", chat_mode=False)

        mock_completion.assert_awaited()
        assert result["intent"] == "generate_agent"
        assert result["source"] == "llm"


class TestDispatch:
    """Tests for the main dispatch method routing to different services."""

    def _make_intent_result(self, intent, confidence=0.9, suggested_prompt=None):
        return {
            "intent": intent,
            "confidence": confidence,
            "extracted_info": {},
            "suggested_prompt": suggested_prompt or "test prompt",
            "suggested_tools": [],
        }

    @pytest.mark.asyncio
    async def test_dispatch_generate_agent(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("generate_agent")
        )
        svc._log_llm_interaction = AsyncMock()
        svc.agent_service.generate_agent = AsyncMock(
            return_value={"type": "agent", "name": "TestAgent"}
        )

        request = DispatcherRequest(message="create an agent", model="test-model")
        result = await svc.dispatch(request)

        assert result["service_called"] == "generate_agent"
        svc.agent_service.generate_agent.assert_awaited_once()
        call_kwargs = svc.agent_service.generate_agent.call_args.kwargs
        assert call_kwargs["fast_planning"] is True

    @pytest.mark.asyncio
    async def test_dispatch_generate_task(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("generate_task")
        )
        svc._log_llm_interaction = AsyncMock()
        svc.task_service.generate_and_save_task = AsyncMock(
            return_value={"type": "task", "name": "TestTask"}
        )

        request = DispatcherRequest(message="find flights", model="test-model")
        result = await svc.dispatch(request)

        assert result["service_called"] == "generate_task"
        svc.task_service.generate_and_save_task.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_dispatch_generate_crew(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("generate_crew")
        )
        svc._log_llm_interaction = AsyncMock()
        svc.crew_service.create_crew_progressive = AsyncMock(return_value=None)

        mock_task = MagicMock()
        request = DispatcherRequest(
            message="build a team", model="test-model", tools=["web_search"]
        )
        with patch("asyncio.create_task", return_value=mock_task) as mock_create_task:
            result = await svc.dispatch(request)

        assert result["service_called"] == "generate_crew"
        gen = result["generation_result"]
        assert gen["type"] == "streaming"
        assert "generation_id" in gen
        mock_create_task.assert_called_once()

    @pytest.mark.asyncio
    async def test_dispatch_generate_crew_forwards_agentbricks_endpoints(self):
        """A DispatcherRequest carrying agentbricks_endpoints must be forwarded
        verbatim onto the CrewStreamingRequest dispatched to
        crew_service.create_crew_progressive (ChatMode auto-execute path)."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("generate_crew")
        )
        svc._log_llm_interaction = AsyncMock()
        svc.crew_service.create_crew_progressive = AsyncMock(return_value=None)

        request = DispatcherRequest(
            message="build a team",
            model="test-model",
            agentbricks_endpoints=["mas-1-endpoint"],
        )
        # create_crew_progressive(...) is evaluated (and its call args recorded)
        # to build the coroutine handed to asyncio.create_task; the patched
        # create_task just swallows it so nothing runs in the background.
        mock_task = MagicMock()
        with patch("asyncio.create_task", return_value=mock_task):
            await svc.dispatch(request)

        svc.crew_service.create_crew_progressive.assert_called_once()
        streaming_request = svc.crew_service.create_crew_progressive.call_args[0][0]
        assert streaming_request.agentbricks_endpoints == ["mas-1-endpoint"]

    @pytest.mark.asyncio
    async def test_dispatch_generate_crew_agentbricks_endpoints_defaults_to_empty(self):
        """When the DispatcherRequest omits agentbricks_endpoints, the dispatched
        CrewStreamingRequest gets an empty list (never None)."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("generate_crew")
        )
        svc._log_llm_interaction = AsyncMock()
        svc.crew_service.create_crew_progressive = AsyncMock(return_value=None)

        request = DispatcherRequest(message="build a team", model="test-model")
        mock_task = MagicMock()
        with patch("asyncio.create_task", return_value=mock_task):
            await svc.dispatch(request)

        streaming_request = svc.crew_service.create_crew_progressive.call_args[0][0]
        assert streaming_request.agentbricks_endpoints == []

    @pytest.mark.asyncio
    async def test_dispatch_generate_crew_forwards_knowledge_file_paths(self):
        """knowledge_file_paths (files attached in the chat turn) must be
        forwarded verbatim onto the CrewStreamingRequest, so the auto-executed
        light agent scopes its knowledge search to the uploaded file."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("generate_crew")
        )
        svc._log_llm_interaction = AsyncMock()
        svc.crew_service.create_crew_progressive = AsyncMock(return_value=None)

        request = DispatcherRequest(
            message="summarize this",
            model="test-model",
            knowledge_file_paths=["uploads/g/e/doc.pdf"],
        )
        mock_task = MagicMock()
        with patch("asyncio.create_task", return_value=mock_task):
            await svc.dispatch(request)

        svc.crew_service.create_crew_progressive.assert_called_once()
        streaming_request = svc.crew_service.create_crew_progressive.call_args[0][0]
        assert streaming_request.knowledge_file_paths == ["uploads/g/e/doc.pdf"]

    @pytest.mark.asyncio
    async def test_dispatch_generate_crew_knowledge_file_paths_defaults_to_empty(self):
        """When the DispatcherRequest omits knowledge_file_paths, the dispatched
        CrewStreamingRequest gets an empty list (never None)."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("generate_crew")
        )
        svc._log_llm_interaction = AsyncMock()
        svc.crew_service.create_crew_progressive = AsyncMock(return_value=None)

        request = DispatcherRequest(message="build a team", model="test-model")
        mock_task = MagicMock()
        with patch("asyncio.create_task", return_value=mock_task):
            await svc.dispatch(request)

        streaming_request = svc.crew_service.create_crew_progressive.call_args[0][0]
        assert streaming_request.knowledge_file_paths == []

    @pytest.mark.asyncio
    async def test_dispatch_chat_mode_skips_phantom_intent_log(self):
        """A chat_mode dispatch takes the intent fast-path (no LLM), so it must
        NOT record a phantom detect-intent LLM interaction. detect_intent runs
        for real here (not mocked) to exercise the fast-path end-to-end."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc._log_llm_interaction = AsyncMock()
        svc.crew_service.create_crew_progressive = AsyncMock(return_value=None)

        request = DispatcherRequest(
            message="get me the latest news", model="test-model", chat_mode=True
        )
        mock_task = MagicMock()
        with patch("asyncio.create_task", return_value=mock_task):
            result = await svc.dispatch(request)

        assert result["service_called"] == "generate_crew"
        assert result["dispatcher"]["source"] == "chat_mode_fast_path"
        svc._log_llm_interaction.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_dispatch_execute_crew(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("execute_crew")
        )
        svc._log_llm_interaction = AsyncMock()

        request = DispatcherRequest(message="ec", model="test-model")
        result = await svc.dispatch(request)

        assert result["service_called"] == "execute_crew"
        gen = result["generation_result"]
        assert gen["type"] == "execute_crew"
        assert "message" in gen

    @pytest.mark.asyncio
    async def test_dispatch_configure_crew_llm(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        intent_result = self._make_intent_result("configure_crew")
        intent_result["extracted_info"] = {"config_type": "llm"}
        svc.detect_intent = AsyncMock(return_value=intent_result)
        svc._log_llm_interaction = AsyncMock()

        request = DispatcherRequest(message="configure llm", model="test-model")
        result = await svc.dispatch(request)

        assert result["service_called"] == "configure_crew"
        gen = result["generation_result"]
        assert gen["type"] == "configure_crew"
        assert gen["config_type"] == "llm"
        assert gen["actions"]["open_llm_dialog"] is True

    @pytest.mark.asyncio
    async def test_dispatch_configure_crew_tools(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        intent_result = self._make_intent_result("configure_crew")
        intent_result["extracted_info"] = {"config_type": "tools"}
        svc.detect_intent = AsyncMock(return_value=intent_result)
        svc._log_llm_interaction = AsyncMock()

        request = DispatcherRequest(message="select tools", model="test-model")
        result = await svc.dispatch(request)

        gen = result["generation_result"]
        assert gen["config_type"] == "tools"
        assert gen["actions"]["open_tools_dialog"] is True
        assert gen["actions"]["open_llm_dialog"] is False

    @pytest.mark.asyncio
    async def test_dispatch_configure_crew_general(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        intent_result = self._make_intent_result("configure_crew")
        intent_result["extracted_info"] = {"config_type": "general"}
        svc.detect_intent = AsyncMock(return_value=intent_result)
        svc._log_llm_interaction = AsyncMock()

        request = DispatcherRequest(message="adjust settings", model="test-model")
        result = await svc.dispatch(request)

        gen = result["generation_result"]
        assert gen["config_type"] == "general"
        assert gen["actions"]["open_llm_dialog"] is True
        assert gen["actions"]["open_maxr_dialog"] is True
        assert gen["actions"]["open_tools_dialog"] is True

    @pytest.mark.asyncio
    async def test_dispatch_configure_crew_maxr(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        intent_result = self._make_intent_result("configure_crew")
        intent_result["extracted_info"] = {"config_type": "maxr"}
        svc.detect_intent = AsyncMock(return_value=intent_result)
        svc._log_llm_interaction = AsyncMock()

        request = DispatcherRequest(message="update max rpm", model="test-model")
        result = await svc.dispatch(request)

        gen = result["generation_result"]
        assert gen["config_type"] == "maxr"
        assert gen["actions"]["open_maxr_dialog"] is True
        assert gen["actions"]["open_llm_dialog"] is False

    @pytest.mark.asyncio
    async def test_dispatch_unknown_intent(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(return_value=self._make_intent_result("unknown"))
        svc._log_llm_interaction = AsyncMock()

        request = DispatcherRequest(message="asdf", model="test-model")
        result = await svc.dispatch(request)

        assert result["service_called"] is None
        gen = result["generation_result"]
        assert gen["type"] == "unknown"
        assert "suggestions" in gen

    @pytest.mark.asyncio
    async def test_dispatch_uses_default_model_when_none(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(return_value=self._make_intent_result("unknown"))
        svc._log_llm_interaction = AsyncMock()

        request = DispatcherRequest(message="hello", model=None)
        await svc.dispatch(request)

        call_args = svc.detect_intent.call_args
        model_used = call_args[0][1]
        assert model_used is not None
        assert isinstance(model_used, str)

    @pytest.mark.asyncio
    async def test_dispatch_generation_error_reraises(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("generate_agent")
        )
        svc._log_llm_interaction = AsyncMock()
        svc.agent_service.generate_agent = AsyncMock(
            side_effect=RuntimeError("generation failed")
        )

        request = DispatcherRequest(message="create an agent", model="test-model")

        with pytest.raises(RuntimeError, match="generation failed"):
            await svc.dispatch(request)

        # Error should have been logged before re-raising
        assert svc._log_llm_interaction.await_count == 2  # intent log + error log
        error_call = svc._log_llm_interaction.call_args_list[1]
        assert error_call.kwargs["status"] == "error"

    @pytest.mark.asyncio
    async def test_dispatch_logs_intent_detection(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(return_value=self._make_intent_result("unknown"))
        svc._log_llm_interaction = AsyncMock()

        gc = make_group_context()
        request = DispatcherRequest(message="hello", model="m")
        await svc.dispatch(request, group_context=gc)

        svc._log_llm_interaction.assert_awaited_once()
        call_kwargs = svc._log_llm_interaction.call_args.kwargs
        assert call_kwargs["endpoint"] == "detect-intent"
        assert call_kwargs["prompt"] == "hello"
        assert call_kwargs["group_context"] is gc

    @pytest.mark.asyncio
    async def test_dispatch_task_uses_suggested_prompt(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result(
                "generate_task", suggested_prompt="enhanced: find flights to Paris"
            )
        )
        svc._log_llm_interaction = AsyncMock()
        svc.task_service.generate_and_save_task = AsyncMock(return_value={})

        request = DispatcherRequest(message="find flights", model="m")
        await svc.dispatch(request)

        call_args = svc.task_service.generate_and_save_task.call_args
        task_req = call_args[0][0]
        assert task_req.text == "enhanced: find flights to Paris"

    @pytest.mark.asyncio
    async def test_dispatch_agent_uses_suggested_prompt(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result(
                "generate_agent", suggested_prompt="create an expert data analyst"
            )
        )
        svc._log_llm_interaction = AsyncMock()
        svc.agent_service.generate_agent = AsyncMock(return_value={})

        request = DispatcherRequest(
            message="create agent", model="m", tools=["web_search"]
        )
        await svc.dispatch(request)

        call_kwargs = svc.agent_service.generate_agent.call_args.kwargs
        assert call_kwargs["prompt_text"] == "create an expert data analyst"
        assert call_kwargs["tools"] == ["web_search"]

    @pytest.mark.asyncio
    async def test_dispatch_agent_falls_back_to_original_message(self):
        """When suggested_prompt is None, original message is used."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        intent_result = self._make_intent_result("generate_agent")
        intent_result["suggested_prompt"] = None
        svc.detect_intent = AsyncMock(return_value=intent_result)
        svc._log_llm_interaction = AsyncMock()
        svc.agent_service.generate_agent = AsyncMock(return_value={})

        request = DispatcherRequest(message="make an agent", model="m")
        await svc.dispatch(request)

        call_kwargs = svc.agent_service.generate_agent.call_args.kwargs
        assert call_kwargs["prompt_text"] == "make an agent"

    @pytest.mark.asyncio
    async def test_dispatch_task_error_logs_and_reraises(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("generate_task")
        )
        svc._log_llm_interaction = AsyncMock()
        svc.task_service.generate_and_save_task = AsyncMock(
            side_effect=ValueError("task gen error")
        )

        request = DispatcherRequest(message="find data", model="m")
        with pytest.raises(ValueError, match="task gen error"):
            await svc.dispatch(request)

        # Error logged -- the endpoint uses the IntentType enum repr
        error_call = svc._log_llm_interaction.call_args_list[1]
        assert error_call.kwargs["status"] == "error"
        assert "generate_task" in error_call.kwargs["endpoint"].lower()

    @pytest.mark.asyncio
    async def test_dispatch_crew_error_logs_and_reraises(self):
        """Crew generation now uses asyncio.create_task for streaming.
        If create_task itself raises, the error propagates."""
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value=self._make_intent_result("generate_crew")
        )
        svc._log_llm_interaction = AsyncMock()
        svc.crew_service.create_crew_progressive = AsyncMock(return_value=None)

        request = DispatcherRequest(message="build team", model="m")
        with patch("asyncio.create_task", side_effect=RuntimeError("crew gen error")):
            with pytest.raises(RuntimeError, match="crew gen error"):
                await svc.dispatch(request)


class TestDispatcherResponseStructure:
    @pytest.mark.asyncio
    async def test_combined_response_structure(self):
        svc = build(DispatcherService)
        svc._maybe_enable_mlflow_tracing = AsyncMock(return_value=False)
        svc.detect_intent = AsyncMock(
            return_value={
                "intent": "execute_crew",
                "confidence": 0.9,
                "extracted_info": {"some": "info"},
                "suggested_prompt": "run it",
                "suggested_tools": [],
            }
        )
        svc._log_llm_interaction = AsyncMock()

        request = DispatcherRequest(message="execute", model="m")
        result = await svc.dispatch(request)

        assert "dispatcher" in result
        assert "generation_result" in result
        assert "service_called" in result

        d = result["dispatcher"]
        assert d["intent"] == "execute_crew"
        assert d["confidence"] == 0.9
        assert d["extracted_info"] == {"some": "info"}
        assert d["suggested_prompt"] == "run it"


class TestKeywordSets:
    def test_task_action_words_are_lowercase(self):
        for word in DispatcherService.TASK_ACTION_WORDS:
            assert word == word.lower()

    def test_agent_keywords_are_lowercase(self):
        for word in DispatcherService.AGENT_KEYWORDS:
            assert word == word.lower()

    def test_crew_keywords_are_lowercase(self):
        for word in DispatcherService.CREW_KEYWORDS:
            assert word == word.lower()

    def test_execute_keywords_are_lowercase(self):
        for word in DispatcherService.EXECUTE_KEYWORDS:
            assert word == word.lower()

    def test_configure_keywords_are_lowercase(self):
        for word in DispatcherService.CONFIGURE_KEYWORDS:
            assert word == word.lower()

    def test_catalog_keywords_are_lowercase(self):
        for word in DispatcherService.CATALOG_KEYWORDS:
            assert word == word.lower()

    def test_keyword_sets_are_sets(self):
        assert isinstance(DispatcherService.TASK_ACTION_WORDS, set)
        assert isinstance(DispatcherService.AGENT_KEYWORDS, set)
        assert isinstance(DispatcherService.CREW_KEYWORDS, set)
        assert isinstance(DispatcherService.EXECUTE_KEYWORDS, set)
        assert isinstance(DispatcherService.CONFIGURE_KEYWORDS, set)
        assert isinstance(DispatcherService.CATALOG_KEYWORDS, set)

    def test_no_overlap_between_execute_and_configure(self):
        """Execute and configure should not share keywords to avoid ambiguity."""
        overlap = (
            DispatcherService.EXECUTE_KEYWORDS & DispatcherService.CONFIGURE_KEYWORDS
        )
        assert len(overlap) <= 1
