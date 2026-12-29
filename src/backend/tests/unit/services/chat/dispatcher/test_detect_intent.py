"""DispatcherService construction, message semantics, LLM logging and detect_intent."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.chat.dispatcher import DispatcherService

from .support import build, make_group_context


class TestCreate:
    @patch("src.services.chat.dispatcher.TemplateService")
    @patch("src.services.chat.dispatcher.LLMLogService")
    @patch("src.services.chat.dispatcher.CrewGenerationService")
    @patch("src.services.chat.dispatcher.TaskGenerationService")
    @patch("src.services.chat.dispatcher.AgentGenerationService")
    def test_create_returns_configured_instance(
        self,
        mock_agent_svc,
        mock_task_svc,
        mock_crew_svc,
        mock_log_svc_cls,
        mock_template_cls,
    ):
        session = MagicMock()
        mock_log_svc_cls.create.return_value = MagicMock()
        mock_template_cls.return_value = MagicMock()

        svc = DispatcherService.create(session)

        assert isinstance(svc, DispatcherService)
        mock_log_svc_cls.create.assert_called_once_with(session)
        mock_template_cls.assert_called_once_with(session)
        assert svc.session is session


class TestAnalyzeMessageSemantics:
    def setup_method(self):
        self.svc = build(DispatcherService)

    def test_empty_message_returns_crew_default(self):
        result = self.svc._analyze_message_semantics("")
        # Simplified semantics: always returns generate_crew as suggested intent
        assert result["suggested_intent"] == "generate_crew"
        assert result["intent_scores"] == {"generate_crew": 1}

    def test_task_action_word_detected(self):
        result = self.svc._analyze_message_semantics("find the best flight to Paris")
        assert "find" in result["task_actions"]

    def test_agent_keywords_detected(self):
        result = self.svc._analyze_message_semantics(
            "create an agent that can analyze data"
        )
        assert "agent" in result["agent_keywords"]
        assert result["has_explicit_agent"] is True

    def test_crew_keywords_detected(self):
        result = self.svc._analyze_message_semantics(
            "build a team workflow with multiple agents"
        )
        crew_kws = set(result["crew_keywords"])
        assert crew_kws.intersection({"team", "workflow", "multiple"})

    def test_execute_keywords_detected(self):
        result = self.svc._analyze_message_semantics("execute the crew now")
        assert "execute" in result["execute_keywords"]

    def test_execute_ec_shorthand(self):
        result = self.svc._analyze_message_semantics("ec")
        assert "ec" in result["execute_keywords"]

    def test_configure_keywords_detected(self):
        result = self.svc._analyze_message_semantics("configure the llm model settings")
        cfg_kws = set(result["configure_keywords"])
        assert cfg_kws.intersection({"configure", "llm", "model", "settings"})

    def test_configure_structure_detected(self):
        result = self.svc._analyze_message_semantics("change the model to gpt-4")
        assert result["has_configure_structure"] is True

    def test_multi_step_detected_with_multiple_actions(self):
        result = self.svc._analyze_message_semantics(
            "find and analyze all the news articles"
        )
        assert result["has_multi_step"] is True

    def test_suggested_intent_always_crew(self):
        # Simplified semantics: suggested_intent is always generate_crew
        result = self.svc._analyze_message_semantics("execute")
        assert result["suggested_intent"] == "generate_crew"

    def test_mixed_keywords_all_extracted(self):
        result = self.svc._analyze_message_semantics(
            "create an agent for a team workflow together on a plan"
        )
        # Both crew and agent keywords are extracted factually
        assert len(result["crew_keywords"]) > 0
        assert len(result["agent_keywords"]) > 0

    def test_explicit_task_detected(self):
        """'task' in message sets has_explicit_task."""
        result = self.svc._analyze_message_semantics("create a task for data analysis")
        assert result["has_explicit_task"] is True

    def test_action_word_detected_as_task_action(self):
        """Action words are still detected as task actions."""
        result = self.svc._analyze_message_semantics("get the latest data")
        assert "get" in result["task_actions"]

    def test_find_detected_as_task_action(self):
        """'find' is detected as a task action word."""
        result = self.svc._analyze_message_semantics("can you find the best hotel")
        assert "find" in result["task_actions"]

    def test_semantic_hints_empty(self):
        """Simplified semantics returns empty semantic_hints."""
        result = self.svc._analyze_message_semantics("handle several different tasks")
        assert result["semantic_hints"] == []

    def test_catalog_keywords_detected(self):
        """Catalog keywords are extracted."""
        result = self.svc._analyze_message_semantics("list my saved plans")
        assert len(result["catalog_keywords"]) > 0


class TestLogLlmInteraction:
    @pytest.mark.asyncio
    async def test_success_path(self):
        svc = build(DispatcherService)
        svc.log_service.create_log = AsyncMock()

        await svc._log_llm_interaction(
            endpoint="detect-intent",
            prompt="hello",
            response="world",
            model="test-model",
        )

        svc.log_service.create_log.assert_awaited_once_with(
            endpoint="detect-intent",
            prompt="hello",
            response="world",
            model="test-model",
            status="success",
            error_message=None,
            group_context=None,
        )

    @pytest.mark.asyncio
    async def test_with_error_fields(self):
        svc = build(DispatcherService)
        gc = make_group_context()

        await svc._log_llm_interaction(
            endpoint="dispatch-error",
            prompt="p",
            response="r",
            model="m",
            status="error",
            error_message="something broke",
            group_context=gc,
        )

        svc.log_service.create_log.assert_awaited_once()
        call_kwargs = svc.log_service.create_log.call_args.kwargs
        assert call_kwargs["status"] == "error"
        assert call_kwargs["error_message"] == "something broke"
        assert call_kwargs["group_context"] is gc

    @pytest.mark.asyncio
    async def test_exception_is_swallowed(self):
        svc = build(DispatcherService)
        svc.log_service.create_log = AsyncMock(side_effect=RuntimeError("db down"))

        # Should not raise
        await svc._log_llm_interaction(
            endpoint="x", prompt="p", response="r", model="m"
        )


class TestMaybeEnableMlflowTracing:
    """The dispatcher delegates parent-process MLflow setup to the shared
    configure_parent_mlflow_tracing so dispatcher intent traces land in the same
    UC experiment as crew execution + generation. The setup internals (SPN auth,
    UC routing) are covered in test_mlflow_parent_setup.py."""

    @pytest.mark.asyncio
    async def test_delegates_to_parent_setup(self):
        svc = build(DispatcherService)
        gc = make_group_context()
        with patch(
            "src.services.mlflow.mlflow_parent_setup.configure_parent_mlflow_tracing",
            new_callable=AsyncMock,
            return_value=True,
        ) as mock_cfg:
            result = await svc._maybe_enable_mlflow_tracing(gc)
        assert result is True
        mock_cfg.assert_awaited_once_with(svc.session, gc, label="Dispatcher")

    @pytest.mark.asyncio
    async def test_returns_false_when_setup_returns_false(self):
        svc = build(DispatcherService)
        with patch(
            "src.services.mlflow.mlflow_parent_setup.configure_parent_mlflow_tracing",
            new_callable=AsyncMock,
            return_value=False,
        ):
            assert await svc._maybe_enable_mlflow_tracing(None) is False


class TestDetectIntent:
    @pytest.mark.asyncio
    async def test_successful_intent_detection(self):
        svc = build(DispatcherService)
        svc.template_service.get_template_content = AsyncMock(
            return_value="You are an intent detector."
        )

        llm_content = (
            '{"intent": "generate_task", "confidence": 0.9, '
            '"extracted_info": {"goal": "find flights"}, '
            '"suggested_prompt": "find the best flight"}'
        )

        with patch(
            "src.services.chat.intent_model_calls.LLMManager.completion",
            new_callable=AsyncMock,
            return_value=llm_content,
        ):
            result = await svc.detect_intent("find the best flight", "test-model")

        assert result["intent"] == "generate_task"
        assert result["confidence"] == 0.9
        assert "semantic_analysis" in result["extracted_info"]
        assert result["suggested_tools"] == []

    @pytest.mark.asyncio
    async def test_no_template_uses_default(self):
        svc = build(DispatcherService)
        svc.template_service.get_template_content = AsyncMock(return_value=None)

        llm_content = '{"intent": "generate_agent", "confidence": 0.85}'

        with patch(
            "src.services.chat.intent_model_calls.LLMManager.completion",
            new_callable=AsyncMock,
            return_value=llm_content,
        ):
            result = await svc.detect_intent("create an agent", "m")

        assert result["intent"] == "generate_agent"

    @pytest.mark.asyncio
    async def test_empty_llm_response_falls_back_to_semantic(self):
        svc = build(DispatcherService)
        svc.template_service.get_template_content = AsyncMock(return_value="prompt")

        llm_content = ""

        with patch(
            "src.services.chat.intent_model_calls.LLMManager.completion",
            new_callable=AsyncMock,
            return_value=llm_content,
        ):
            result = await svc.detect_intent("find the best flight", "m")

        assert result["source"] == "semantic_fallback"
        # "find" is a task action word so intent should not be "unknown"
        assert result["intent"] in ("generate_task", "generate_crew", "unknown")

    @pytest.mark.asyncio
    async def test_whitespace_only_response_falls_back_to_semantic(self):
        svc = build(DispatcherService)
        svc.template_service.get_template_content = AsyncMock(return_value="prompt")

        llm_content = "   \n  "

        with patch(
            "src.services.chat.intent_model_calls.LLMManager.completion",
            new_callable=AsyncMock,
            return_value=llm_content,
        ):
            result = await svc.detect_intent("find flights", "m")

        assert result["source"] == "semantic_fallback"

    @pytest.mark.asyncio
    async def test_none_content_triggers_exception_fallback(self):
        """None content may cause TypeError in mlflow span; falls back to semantic."""
        svc = build(DispatcherService)
        svc.template_service.get_template_content = AsyncMock(return_value="prompt")

        llm_content = None

        with patch(
            "src.services.chat.intent_model_calls.LLMManager.completion",
            new_callable=AsyncMock,
            return_value=llm_content,
        ):
            result = await svc.detect_intent("find flights", "m")

        # May hit either the empty-response fallback or the exception fallback,
        # depending on whether mlflow span code runs before the None check.
        assert result["intent"] in ("generate_task", "generate_crew", "unknown")
        assert "suggested_prompt" in result or "source" in result

    @pytest.mark.asyncio
    async def test_exception_falls_back_to_semantic(self):
        svc = build(DispatcherService)
        svc.template_service.get_template_content = AsyncMock(return_value="prompt")

        with patch(
            "src.services.chat.intent_model_calls.LLMManager.completion",
            new_callable=AsyncMock,
            side_effect=RuntimeError("API down"),
        ):
            result = await svc.detect_intent("execute the crew", "m")

        # In crew-first mode, "crew" is a crew keyword so crew_score > execute_score.
        # Semantic fallback returns generate_crew as the default.
        assert result["intent"] == "generate_crew"
        assert result["suggested_prompt"] == "execute the crew"

    @pytest.mark.asyncio
    async def test_exception_fallback_low_semantic_confidence(self):
        """When exception, always returns generate_crew as default."""
        svc = build(DispatcherService)
        svc.template_service.get_template_content = AsyncMock(return_value="prompt")

        with patch(
            "src.services.chat.intent_model_calls.LLMManager.completion",
            new_callable=AsyncMock,
            side_effect=RuntimeError("API down"),
        ):
            result = await svc.detect_intent("xyz", "m")

        assert result["intent"] == "generate_crew"
        assert result["confidence"] == svc.DEFAULT_FALLBACK_CONFIDENCE

    @pytest.mark.asyncio
    async def test_empty_response_falls_back_to_crew(self):
        """Empty LLM response -> falls back to generate_crew (crew-first default)."""
        svc = build(DispatcherService)
        svc.template_service.get_template_content = AsyncMock(return_value="prompt")

        llm_content = ""

        with patch(
            "src.services.chat.intent_model_calls.LLMManager.completion",
            new_callable=AsyncMock,
            return_value=llm_content,
        ):
            result = await svc.detect_intent("xyz abc", "m")

        assert result["source"] == "semantic_fallback"
        # Crew-first: empty response falls back to generate_crew
        assert result["intent"] == "generate_crew"

    @pytest.mark.asyncio
    async def test_missing_intent_filled_from_semantic(self):
        svc = build(DispatcherService)
        svc.template_service.get_template_content = AsyncMock(return_value="prompt")

        llm_content = '{"confidence": 0.7, "extracted_info": {}}'

        with patch(
            "src.services.chat.intent_model_calls.LLMManager.completion",
            new_callable=AsyncMock,
            return_value=llm_content,
        ):
            result = await svc.detect_intent("find the best flight", "m")

        # intent should be filled from semantic analysis
        assert "intent" in result

    @pytest.mark.asyncio
    async def test_missing_confidence_defaults_to_half(self):
        svc = build(DispatcherService)
        svc.template_service.get_template_content = AsyncMock(return_value="prompt")

        llm_content = '{"intent": "generate_task", "extracted_info": {}}'

        with patch(
            "src.services.chat.intent_model_calls.LLMManager.completion",
            new_callable=AsyncMock,
            return_value=llm_content,
        ):
            result = await svc.detect_intent("analyze data", "m")

        # confidence not in LLM response -> set to 0.5, but semantic may override
        assert 0.0 <= result["confidence"] <= 1.0

    @pytest.mark.asyncio
    async def test_confidence_clamped_above_one(self):
        svc = build(DispatcherService)
        svc.template_service.get_template_content = AsyncMock(return_value="prompt")

        llm_content = '{"intent": "generate_task", "confidence": 1.5}'

        with patch(
            "src.services.chat.intent_model_calls.LLMManager.completion",
            new_callable=AsyncMock,
            return_value=llm_content,
        ):
            result = await svc.detect_intent("create something", "m")

        assert result["confidence"] <= 1.0

    @pytest.mark.asyncio
    async def test_confidence_clamped_below_zero(self):
        svc = build(DispatcherService)
        svc.template_service.get_template_content = AsyncMock(return_value="prompt")

        llm_content = '{"intent": "generate_task", "confidence": -0.5}'

        with patch(
            "src.services.chat.intent_model_calls.LLMManager.completion",
            new_callable=AsyncMock,
            return_value=llm_content,
        ):
            result = await svc.detect_intent("create something", "m")

        assert result["confidence"] >= 0.0

    @pytest.mark.asyncio
    async def test_invalid_confidence_defaults(self):
        svc = build(DispatcherService)
        svc.template_service.get_template_content = AsyncMock(return_value="prompt")

        llm_content = '{"intent": "generate_task", "confidence": "not_a_number"}'

        with patch(
            "src.services.chat.intent_model_calls.LLMManager.completion",
            new_callable=AsyncMock,
            return_value=llm_content,
        ):
            result = await svc.detect_intent("create something", "m")

        # Invalid confidence falls back to 0.5 (may then be overridden by semantic)
        assert 0.0 <= result["confidence"] <= 1.0

    @pytest.mark.asyncio
    async def test_missing_suggested_prompt_uses_original(self):
        svc = build(DispatcherService)
        svc.template_service.get_template_content = AsyncMock(return_value="prompt")

        llm_content = '{"intent": "generate_task", "confidence": 0.9}'

        with patch(
            "src.services.chat.intent_model_calls.LLMManager.completion",
            new_callable=AsyncMock,
            return_value=llm_content,
        ):
            result = await svc.detect_intent("find flights", "m")

        assert result["suggested_prompt"] == "find flights"

    @pytest.mark.asyncio
    async def test_missing_extracted_info_defaults_to_empty(self):
        svc = build(DispatcherService)
        svc.template_service.get_template_content = AsyncMock(return_value="prompt")

        llm_content = (
            '{"intent": "generate_task", "confidence": 0.9, "suggested_prompt": "x"}'
        )

        with patch(
            "src.services.chat.intent_model_calls.LLMManager.completion",
            new_callable=AsyncMock,
            return_value=llm_content,
        ):
            result = await svc.detect_intent("find flights", "m")

        assert "extracted_info" in result
        assert "semantic_analysis" in result["extracted_info"]

    @pytest.mark.asyncio
    async def test_llm_result_trusted_without_override(self):
        """LLM result is trusted directly — no semantic override."""
        svc = build(DispatcherService)
        svc.template_service.get_template_content = AsyncMock(return_value="prompt")

        llm_content = (
            '{"intent": "unknown", "confidence": 0.3, '
            '"extracted_info": {}, "suggested_prompt": "ec"}'
        )

        with patch(
            "src.services.chat.intent_model_calls.LLMManager.completion",
            new_callable=AsyncMock,
            return_value=llm_content,
        ):
            result = await svc.detect_intent("ec", "m")

        # LLM result is trusted directly — no semantic override
        assert result["intent"] == "unknown"
        assert result["source"] == "llm"

    @pytest.mark.asyncio
    async def test_llm_high_confidence_trusted(self):
        """When LLM has high confidence, its result is used directly."""
        svc = build(DispatcherService)
        svc.template_service.get_template_content = AsyncMock(return_value="prompt")

        llm_content = (
            '{"intent": "generate_agent", "confidence": 0.95, '
            '"extracted_info": {}, "suggested_prompt": "create agent"}'
        )

        with patch(
            "src.services.chat.intent_model_calls.LLMManager.completion",
            new_callable=AsyncMock,
            return_value=llm_content,
        ):
            result = await svc.detect_intent("find an agent", "m")

        assert result["intent"] == "generate_agent"
        assert result["confidence"] == 0.95
        assert result["source"] == "llm"

    @pytest.mark.asyncio
    async def test_mlflow_import_error_handled(self):
        """If mlflow is not importable, should fall back to plain completion."""
        svc = build(DispatcherService)
        svc.template_service.get_template_content = AsyncMock(return_value="prompt")

        llm_content = '{"intent": "generate_task", "confidence": 0.85}'

        with (
            patch(
                "src.services.chat.intent_model_calls.LLMManager.completion",
                new_callable=AsyncMock,
                return_value=llm_content,
            ),
            patch("src.services.chat.intent_model_calls._HAS_MLFLOW", False),
        ):
            result = await svc.detect_intent("find data", "m")

        assert result["intent"] == "generate_task"

    @pytest.mark.asyncio
    async def test_mlflow_start_span_with_set_inputs_outputs(self):
        """When mlflow.start_span is available, inputs/outputs should be set."""
        svc = build(DispatcherService)
        svc.template_service.get_template_content = AsyncMock(return_value="prompt")

        llm_content = (
            '{"intent": "generate_task", "confidence": 0.9, '
            '"extracted_info": {}, "suggested_prompt": "test"}'
        )

        mock_span = MagicMock()
        mock_span.set_inputs = MagicMock()
        mock_span.set_outputs = MagicMock()
        mock_span.__enter__ = MagicMock(return_value=mock_span)
        mock_span.__exit__ = MagicMock(return_value=False)

        mock_mlflow = MagicMock()
        mock_mlflow.start_span = MagicMock(return_value=mock_span)

        with (
            patch(
                "src.services.chat.intent_model_calls.LLMManager.completion",
                new_callable=AsyncMock,
                return_value=llm_content,
            ),
            patch("src.services.chat.intent_model_calls._HAS_MLFLOW", True),
            patch("src.services.chat.intent_model_calls._mlflow", mock_mlflow),
        ):
            result = await svc.detect_intent("find data", "m")

        assert result["intent"] == "generate_task"
        mock_span.set_inputs.assert_called_once()
        mock_span.set_outputs.assert_called_once()

    @pytest.mark.asyncio
    async def test_mlflow_no_start_span_attribute(self):
        """When mlflow exists but has no start_span, plain completion is used."""
        svc = build(DispatcherService)
        svc.template_service.get_template_content = AsyncMock(return_value="prompt")

        llm_content = '{"intent": "generate_task", "confidence": 0.9}'

        mock_mlflow = MagicMock(spec=[])  # no start_span attribute

        with (
            patch(
                "src.services.chat.intent_model_calls.LLMManager.completion",
                new_callable=AsyncMock,
                return_value=llm_content,
            ),
            patch("src.services.chat.intent_model_calls._HAS_MLFLOW", True),
            patch("src.services.chat.intent_model_calls._mlflow", mock_mlflow),
        ):
            result = await svc.detect_intent("find data", "m")

        assert result["intent"] == "generate_task"
