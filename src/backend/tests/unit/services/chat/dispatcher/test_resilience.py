"""LLM retries, the circuit breaker, the intent cache and model attribution in logs."""

from unittest.mock import AsyncMock, patch

import pytest

from src.core.cache import intent_cache
from src.services.chat.dispatcher import DispatcherService

from .support import build


class TestCallLlmWithRetry:
    @pytest.mark.asyncio
    async def test_retryable_error_retries_and_raises(self):
        """Retryable errors trigger backoff retries, then raise after exhaustion."""
        svc = build(DispatcherService)

        with (
            patch(
                "src.services.chat.intent_model_calls.LLMManager.completion",
                new_callable=AsyncMock,
                side_effect=RuntimeError("timeout error occurred"),
            ),
            patch("asyncio.sleep", new_callable=AsyncMock) as mock_sleep,
        ):
            with pytest.raises(RuntimeError, match="timeout"):
                await svc._call_llm_with_retry(
                    messages=[{"role": "user", "content": "test"}],
                    model="test-model",
                )

            # Should have slept for backoff between retries (LLM_MAX_RETRIES - 1 times)
            assert mock_sleep.await_count == svc.LLM_MAX_RETRIES - 1

    @pytest.mark.asyncio
    async def test_non_retryable_error_raises_immediately(self):
        """Non-retryable errors raise immediately without retry."""
        svc = build(DispatcherService)

        with (
            patch(
                "src.services.chat.intent_model_calls.LLMManager.completion",
                new_callable=AsyncMock,
                side_effect=RuntimeError("invalid api key"),
            ),
            patch("asyncio.sleep", new_callable=AsyncMock) as mock_sleep,
        ):
            with pytest.raises(RuntimeError, match="invalid api key"):
                await svc._call_llm_with_retry(
                    messages=[{"role": "user", "content": "test"}],
                    model="test-model",
                )

            # Should NOT have slept (non-retryable)
            mock_sleep.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_retryable_error_exponential_backoff(self):
        """Backoff doubles each retry attempt."""
        svc = build(DispatcherService)

        with (
            patch(
                "src.services.chat.intent_model_calls.LLMManager.completion",
                new_callable=AsyncMock,
                side_effect=RuntimeError("connection reset"),
            ),
            patch("asyncio.sleep", new_callable=AsyncMock) as mock_sleep,
        ):
            with pytest.raises(RuntimeError, match="connection"):
                await svc._call_llm_with_retry(
                    messages=[{"role": "user", "content": "test"}],
                    model="test-model",
                )

            # Verify exponential backoff: 1.0, 2.0 (not called for last attempt)
            backoffs = [call.args[0] for call in mock_sleep.call_args_list]
            assert backoffs[0] == svc.LLM_INITIAL_BACKOFF * 1  # 2^0
            assert backoffs[1] == svc.LLM_INITIAL_BACKOFF * 2  # 2^1


class TestCircuitBreaker:
    def test_check_circuit_breaker_open_within_reset_time(self):
        """Circuit breaker returns True (open) when failures exceed threshold within reset time."""
        import time as time_mod

        DispatcherService._intent_failures["test-model"] = {
            "count": DispatcherService._failure_threshold,
            "last_failure": time_mod.time(),
        }

        assert DispatcherService._check_circuit_breaker("test-model") is True

    def test_check_circuit_breaker_resets_after_timeout(self):
        """Circuit breaker resets after the reset time has elapsed."""
        import time as time_mod

        DispatcherService._intent_failures["test-model"] = {
            "count": DispatcherService._failure_threshold,
            "last_failure": time_mod.time() - DispatcherService._circuit_reset_time - 1,
        }

        result = DispatcherService._check_circuit_breaker("test-model")
        assert result is False
        # Should have been reset
        assert DispatcherService._intent_failures["test-model"]["count"] == 0

    def test_record_failure_trips_threshold(self):
        """_record_failure logs error when threshold is reached."""
        for _ in range(DispatcherService._failure_threshold):
            DispatcherService._record_failure("fail-model")

        info = DispatcherService._intent_failures["fail-model"]
        assert info["count"] >= DispatcherService._failure_threshold

    def test_record_success_resets_counter(self):
        """_record_success resets the failure counter for the model."""
        DispatcherService._intent_failures["ok-model"] = {
            "count": 3,
            "last_failure": 100,
        }
        DispatcherService._record_success("ok-model")

        assert DispatcherService._intent_failures["ok-model"]["count"] == 0

    def test_record_success_no_op_when_model_not_in_failures(self):
        """_record_success is a no-op if model hasn't failed."""
        DispatcherService._record_success("unknown-model")
        assert "unknown-model" not in DispatcherService._intent_failures

    @pytest.mark.asyncio
    async def test_detect_intent_all_circuits_open_fails_fast(self):
        """When EVERY candidate model's breaker is open, detect_intent fails fast
        without calling any LLM and returns circuit_breaker_fallback."""
        import time as time_mod

        from src.services.chat.dispatcher import DISPATCHER_FALLBACK_MODELS

        svc = build(DispatcherService)
        svc.template_service.get_template_content = AsyncMock(return_value="prompt")

        # Trip the breaker for the preferred model AND every fallback candidate.
        for m in ["cb-model", *DISPATCHER_FALLBACK_MODELS]:
            DispatcherService._intent_failures[m] = {
                "count": DispatcherService._failure_threshold,
                "last_failure": time_mod.time(),
            }

        with patch(
            "src.services.chat.intent_model_calls.LLMManager.completion",
            new_callable=AsyncMock,
        ) as mock_completion:
            result = await svc.detect_intent("hello", "cb-model")

        # No candidate was callable -> no LLM call at all.
        mock_completion.assert_not_awaited()
        assert result["source"] == "circuit_breaker_fallback"
        assert result["intent"] == "generate_crew"
        assert result["confidence"] == svc.DEFAULT_FALLBACK_CONFIDENCE

    @pytest.mark.asyncio
    async def test_detect_intent_skips_open_breaker_and_uses_fallback(self):
        """When only the preferred model's breaker is open, detect_intent skips it
        and succeeds via the next healthy fallback model."""
        import time as time_mod

        svc = build(DispatcherService)
        svc.template_service.get_template_content = AsyncMock(return_value="prompt")

        # Only the preferred model is circuit-broken; fallbacks are healthy.
        DispatcherService._intent_failures["cb-model"] = {
            "count": DispatcherService._failure_threshold,
            "last_failure": time_mod.time(),
        }

        llm_content = (
            '{"intent": "generate_crew", "confidence": 0.95, '
            '"extracted_info": {}, "suggested_prompt": "hello"}'
        )
        with patch(
            "src.services.chat.intent_model_calls.LLMManager.completion",
            new_callable=AsyncMock,
            return_value=llm_content,
        ) as mock_completion:
            result = await svc.detect_intent("hello", "cb-model")

        # A fallback model was called and produced the result.
        mock_completion.assert_awaited()
        assert result["source"] == "llm"
        assert result["intent"] == "generate_crew"

    @pytest.mark.asyncio
    async def test_detect_intent_falls_back_to_next_model_on_error(self):
        """When the first model errors, detect_intent retries the next fallback
        and succeeds with its result."""
        svc = build(DispatcherService)
        svc.template_service.get_template_content = AsyncMock(return_value="prompt")

        good = (
            '{"intent": "generate_crew", "confidence": 0.95, '
            '"extracted_info": {}, "suggested_prompt": "hi"}'
        )
        # First candidate raises a non-retryable error, second returns valid JSON.
        with patch(
            "src.services.chat.intent_model_calls.LLMManager.completion",
            new_callable=AsyncMock,
            side_effect=[RuntimeError("boom"), good],
        ) as mock_completion:
            result = await svc.detect_intent("hi", "m")

        assert mock_completion.await_count == 2
        assert result["source"] == "llm"
        assert result["intent"] == "generate_crew"

    def test_intent_model_candidates_ordering(self):
        """Preferred first, then the fast chain, then a last-resort model — deduped."""
        from src.services.chat.dispatcher import (
            DISPATCHER_FALLBACK_MODELS,
            DispatcherService,
        )

        # No preferred model: the fast chain runs first, crew model appended last.
        cands = DispatcherService._intent_model_candidates(
            None, "databricks-gpt-5-3-codex"
        )
        assert cands == [*DISPATCHER_FALLBACK_MODELS, "databricks-gpt-5-3-codex"]

        # A last-resort already present in the fast chain is not duplicated.
        dupe = DISPATCHER_FALLBACK_MODELS[0]
        assert (
            DispatcherService._intent_model_candidates(None, dupe)
            == DISPATCHER_FALLBACK_MODELS
        )

        # A preferred model is tried before the chain.
        assert DispatcherService._intent_model_candidates("databricks-foo")[0] == (
            "databricks-foo"
        )


class TestIntentCacheHit:
    @pytest.mark.asyncio
    async def test_cache_hit_returns_cached_result(self):
        """When a cached result exists, detect_intent returns it with source='cache'."""
        from src.services.chat.intent_rules import intent_cache_keys

        svc = build(DispatcherService)
        svc.template_service.get_template_content = AsyncMock(return_value="prompt")

        # Pre-populate the cache under the key detect_intent will look up.
        message = "find flights"
        model = "cache-model"
        group_id, cache_key = intent_cache_keys(message, model, None, None)

        cached_result = {
            "intent": "generate_task",
            "confidence": 0.95,
            "extracted_info": {"cached": True},
            "suggested_prompt": message,
            "suggested_tools": ["SomeTool"],
        }

        await intent_cache.set(group_id, cache_key, cached_result)

        with patch(
            "src.services.chat.intent_model_calls.LLMManager.completion",
            new_callable=AsyncMock,
        ) as mock_completion:
            result = await svc.detect_intent(message, model)

        # Should NOT have called LLM
        mock_completion.assert_not_awaited()
        assert result["source"] == "cache"
        assert result["intent"] == "generate_task"
        assert result["confidence"] == 0.95


class TestDetectIntentLoggedModelAttribution:
    """The llmlog row must name the model that ANSWERED. It used to always log
    DEFAULT_DISPATCHER_MODEL with status=success — so a workspace with no
    reachable Databricks endpoint still showed
    "databricks-claude-haiku-4-5 / success" for a result the deterministic
    fallback produced without calling any LLM."""

    @pytest.mark.asyncio
    async def test_logs_the_model_that_answered_not_the_first_candidate(self):
        svc = build(DispatcherService)
        svc.detect_intent = AsyncMock(
            return_value={
                "intent": "generate_crew",
                "confidence": 0.9,
                "extracted_info": {},
                "suggested_prompt": "p",
                "suggested_tools": [],
                "source": "llm",
                "model": "gpt-5-nano",
            }
        )
        svc._log_llm_interaction = AsyncMock()

        await svc.detect_intent_logged("build a crew", "databricks-claude-haiku-4-5")

        kw = svc._log_llm_interaction.call_args.kwargs
        assert kw["model"] == "gpt-5-nano"
        assert kw["status"] == "success"
        assert kw["error_message"] is None

    @pytest.mark.asyncio
    async def test_degraded_fallback_is_not_logged_as_a_model_success(self):
        svc = build(DispatcherService)
        svc.detect_intent = AsyncMock(
            return_value={
                "intent": "generate_crew",
                "confidence": 0.5,
                "extracted_info": {},
                "suggested_prompt": "p",
                "suggested_tools": [],
                "source": "semantic_fallback",
                "model": None,
            }
        )
        svc._log_llm_interaction = AsyncMock()

        await svc.detect_intent_logged("build a crew", "databricks-claude-haiku-4-5")

        kw = svc._log_llm_interaction.call_args.kwargs
        assert kw["status"] == "error"
        assert "semantic_fallback" in kw["error_message"]

    @pytest.mark.asyncio
    async def test_substituted_model_is_reported_end_to_end(self):
        """detect_intent asks for the chain candidate, but a substituted model
        may answer (a Databricks model on a workspace with none configured
        resolves to a local/hosted stand-in). The llmlog row must name the one
        that ran, not the one that was asked for."""
        svc = build(DispatcherService)
        svc.template_service.get_template_content = AsyncMock(return_value="prompt")
        svc._log_llm_interaction = AsyncMock()

        with patch(
            "src.services.chat.intent_model_calls.LLMManager.completion",
            new_callable=AsyncMock,
            # what completion(with_served_model=True) really returns
            return_value=(
                '{"intent": "generate_crew", "confidence": 0.9}',
                "gpt-5-nano",
            ),
        ):
            result = await svc.detect_intent_logged(
                "build a crew to summarise a report", "databricks-claude-haiku-4-5"
            )

        assert result["model"] == "gpt-5-nano"
        kw = svc._log_llm_interaction.call_args.kwargs
        assert kw["model"] == "gpt-5-nano"
        assert kw["status"] == "success"

    @pytest.mark.asyncio
    async def test_bare_string_completion_still_classifies(self):
        """A wrapper/stub that ignores with_served_model returns a plain string;
        that must degrade to an unknown served model, not a failed intent."""
        svc = build(DispatcherService)
        svc.template_service.get_template_content = AsyncMock(return_value="prompt")
        svc._log_llm_interaction = AsyncMock()

        with patch(
            "src.services.chat.intent_model_calls.LLMManager.completion",
            new_callable=AsyncMock,
            return_value='{"intent": "generate_crew", "confidence": 0.9}',
        ):
            result = await svc.detect_intent_logged("build a crew", "some-model")

        assert result["intent"] == "generate_crew"
        assert result["source"] == "llm"
        # Falls back to the candidate name rather than blowing up.
        assert result["model"] == "some-model"

    @pytest.mark.asyncio
    async def test_no_llm_paths_are_not_logged_at_all(self):
        svc = build(DispatcherService)
        svc._log_llm_interaction = AsyncMock()
        for source in ("chat_mode_fast_path", "slash_command"):
            svc.detect_intent = AsyncMock(
                return_value={
                    "intent": "generate_crew",
                    "confidence": 1.0,
                    "extracted_info": {},
                    "suggested_prompt": "p",
                    "suggested_tools": [],
                    "source": source,
                }
            )
            await svc.detect_intent_logged("hi", "m")
        svc._log_llm_interaction.assert_not_awaited()
