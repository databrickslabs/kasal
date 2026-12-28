"""LLMManager: constants, group resolution, completion and its executor."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.llm import embeddings as _embeddings
from src.services.llm.manager import (
    LLMManager,
    _configure_litellm_caching,
    log_dir,
    log_file_path,
)


class TestModuleConstants:
    """Test module-level constants are properly defined."""

    def test_log_dir_is_string(self):
        assert isinstance(log_dir, str)

    def test_log_file_path_ends_with_llm_log(self):
        assert log_file_path.endswith("llm.log")


class TestClassAttributes:
    """Test LLMManager class attributes and circuit breaker config."""

    def test_embedding_failure_tracking_attributes(self):
        assert isinstance(_embeddings._embedding_failures, dict)
        assert isinstance(_embeddings._EMBEDDING_FAILURE_THRESHOLD, int)
        assert isinstance(_embeddings._CIRCUIT_RESET_SECONDS, int)

    def test_circuit_breaker_defaults(self):
        assert _embeddings._EMBEDDING_FAILURE_THRESHOLD == 3
        assert _embeddings._CIRCUIT_RESET_SECONDS == 300

    def test_static_methods_exist(self):
        for name in (
            "_get_group_id_from_context",
            "completion",
            "configure_kasal_llm",
            "get_llm",
            "get_embedding",
        ):
            assert callable(getattr(LLMManager, name))


class TestGetGroupIdFromContext:
    """Test _get_group_id_from_context method."""

    @patch(
        (
            "src.services.llm.manager.LLMManager._get_group_id_from_context.__wrapped__"
            if False
            else "builtins.__import__"
        ),
        side_effect=lambda *a, **kw: __import__(*a, **kw),
    )
    def _helper(self, _):
        pass

    def test_returns_group_id_when_available(self):
        mock_ctx = MagicMock()
        mock_ctx.primary_group_id = "group-abc"
        with patch(
            "src.utils.user_context.UserContext.get_group_context",
            return_value=mock_ctx,
        ):
            result = LLMManager._get_group_id_from_context(required=True)
        assert result == "group-abc"

    def test_raises_when_required_and_no_group_id(self):
        mock_ctx = MagicMock()
        mock_ctx.primary_group_id = None
        with patch(
            "src.utils.user_context.UserContext.get_group_context",
            return_value=mock_ctx,
        ):
            with pytest.raises(ValueError, match="group_id is required"):
                LLMManager._get_group_id_from_context(required=True)

    def test_returns_none_when_not_required_and_no_group_id(self):
        mock_ctx = MagicMock()
        mock_ctx.primary_group_id = None
        with patch(
            "src.utils.user_context.UserContext.get_group_context",
            return_value=mock_ctx,
        ):
            result = LLMManager._get_group_id_from_context(required=False)
        assert result is None

    def test_returns_none_when_context_is_none(self):
        with patch(
            "src.utils.user_context.UserContext.get_group_context", return_value=None
        ):
            result = LLMManager._get_group_id_from_context(required=False)
        assert result is None

    def test_handles_exception_and_raises_when_required(self):
        with patch(
            "src.utils.user_context.UserContext.get_group_context",
            side_effect=RuntimeError("boom"),
        ):
            with pytest.raises(ValueError, match="group_id is required"):
                LLMManager._get_group_id_from_context(required=True)

    def test_handles_exception_and_returns_none_when_not_required(self):
        with patch(
            "src.utils.user_context.UserContext.get_group_context",
            side_effect=RuntimeError("boom"),
        ):
            result = LLMManager._get_group_id_from_context(required=False)
        assert result is None

    def test_returns_none_when_context_has_empty_string_group_id(self):
        mock_ctx = MagicMock()
        mock_ctx.primary_group_id = ""
        with patch(
            "src.utils.user_context.UserContext.get_group_context",
            return_value=mock_ctx,
        ):
            result = LLMManager._get_group_id_from_context(required=False)
        assert result is None


class TestCompletion:
    """Test LLMManager.completion async method."""

    @pytest.mark.asyncio
    async def test_completion_success(self):
        mock_llm = MagicMock()
        mock_llm.call.return_value = "response text"

        with (
            patch.object(
                LLMManager, "_get_group_id_from_context", return_value="group-1"
            ),
            patch.object(
                LLMManager,
                "configure_kasal_llm",
                new_callable=AsyncMock,
                return_value=mock_llm,
            ),
            patch(
                "src.services.llm.manager._run_llm_blocking",
                new_callable=AsyncMock,
                return_value="response text",
            ),
        ):
            result = await LLMManager.completion(
                messages=[{"role": "user", "content": "hello"}],
                model="test-model",
            )

        assert result == "response text"

    @pytest.mark.asyncio
    async def test_completion_raises_on_llm_error(self):
        mock_llm = MagicMock()

        with (
            patch.object(
                LLMManager, "_get_group_id_from_context", return_value="group-1"
            ),
            patch.object(
                LLMManager,
                "configure_kasal_llm",
                new_callable=AsyncMock,
                return_value=mock_llm,
            ),
            patch(
                "src.services.llm.manager._run_llm_blocking",
                new_callable=AsyncMock,
                side_effect=RuntimeError("LLM error"),
            ),
        ):
            with pytest.raises(RuntimeError, match="LLM error"):
                await LLMManager.completion(
                    messages=[{"role": "user", "content": "hello"}],
                    model="test-model",
                )

    @pytest.mark.asyncio
    async def test_completion_sets_max_tokens(self):
        mock_llm = MagicMock()

        with (
            patch.object(
                LLMManager, "_get_group_id_from_context", return_value="group-1"
            ),
            patch.object(
                LLMManager,
                "configure_kasal_llm",
                new_callable=AsyncMock,
                return_value=mock_llm,
            ),
            patch(
                "src.services.llm.manager._run_llm_blocking",
                new_callable=AsyncMock,
                return_value="ok",
            ),
        ):
            await LLMManager.completion(
                messages=[{"role": "user", "content": "hello"}],
                model="test-model",
                max_tokens=8000,
            )

        assert mock_llm.max_tokens == 8000

    @pytest.mark.asyncio
    async def test_completion_floors_tiny_max_tokens(self):
        # Responses-API models (GPT-5/Codex family) reject max_output_tokens
        # below 16 ("integer below minimum value") — the manager floors it so
        # callers never need to know the provider quirk.
        mock_llm = MagicMock()

        with (
            patch.object(
                LLMManager, "_get_group_id_from_context", return_value="group-1"
            ),
            patch.object(
                LLMManager,
                "configure_kasal_llm",
                new_callable=AsyncMock,
                return_value=mock_llm,
            ),
            patch(
                "src.services.llm.manager._run_llm_blocking",
                new_callable=AsyncMock,
                return_value="ok",
            ),
        ):
            await LLMManager.completion(
                messages=[{"role": "user", "content": "ping"}],
                model="databricks-gpt-5-3-codex",
                max_tokens=5,
            )

        assert mock_llm.max_tokens == 16

    @pytest.mark.asyncio
    async def test_completion_emits_llm_span_when_trace_active(self):
        """When a trace is active, completion wraps the call in an LLM span and
        records model/messages as inputs and the response as outputs."""
        mock_llm = MagicMock()
        messages = [{"role": "user", "content": "hello"}]

        mock_span = MagicMock()
        span_cm = MagicMock()
        span_cm.__enter__ = MagicMock(return_value=mock_span)
        span_cm.__exit__ = MagicMock(return_value=False)

        with (
            patch.object(
                LLMManager, "_get_group_id_from_context", return_value="group-1"
            ),
            patch.object(
                LLMManager,
                "configure_kasal_llm",
                new_callable=AsyncMock,
                return_value=mock_llm,
            ),
            patch(
                "src.services.llm.manager._run_llm_blocking",
                new_callable=AsyncMock,
                return_value="response text",
            ),
            patch("mlflow.get_current_active_span", return_value=MagicMock()),
            patch("mlflow.start_span", return_value=span_cm) as mock_start_span,
        ):
            result = await LLMManager.completion(
                messages=messages,
                model="test-model",
                temperature=0.0,
            )

        assert result == "response text"
        mock_start_span.assert_called_once()
        assert mock_start_span.call_args.kwargs.get("span_type") == "LLM"
        inputs = mock_span.set_inputs.call_args.args[0]
        assert inputs["model"] == "test-model"
        assert inputs["messages"] == messages
        assert inputs["temperature"] == 0.0
        outputs = mock_span.set_outputs.call_args.args[0]
        assert outputs["response"] == "response text"

    @pytest.mark.asyncio
    async def test_completion_no_span_when_no_active_trace(self):
        """With no active trace, completion does NOT open a span (so standalone
        callers never spawn an orphan root trace) but still returns the result."""
        mock_llm = MagicMock()

        with (
            patch.object(
                LLMManager, "_get_group_id_from_context", return_value="group-1"
            ),
            patch.object(
                LLMManager,
                "configure_kasal_llm",
                new_callable=AsyncMock,
                return_value=mock_llm,
            ),
            patch(
                "src.services.llm.manager._run_llm_blocking",
                new_callable=AsyncMock,
                return_value="ok",
            ),
            patch("mlflow.get_current_active_span", return_value=None),
            patch("mlflow.start_span") as mock_start_span,
        ):
            result = await LLMManager.completion(
                messages=[{"role": "user", "content": "hi"}],
                model="test-model",
            )

        assert result == "ok"
        mock_start_span.assert_not_called()


class TestConfigureLiteLLMCaching:
    """The legacy LiteLLM path gets an in-memory cache; nothing else.

    It was configurable (LITELLM_CACHE_*, Redis included) through environment
    variables a Databricks App never sets. Disk caching stays off: it
    deserializes pickle from writable files.
    """

    def test_local_cache_is_enabled_with_a_one_hour_ttl(self):
        with patch("src.services.llm.manager.litellm.enable_cache") as mock_enable:
            _configure_litellm_caching()
        mock_enable.assert_called_once_with(type="local", ttl=3600)

    def test_enable_cache_failure_is_swallowed(self):
        with patch(
            "src.services.llm.manager.litellm.enable_cache",
            side_effect=RuntimeError("boom"),
        ):
            _configure_litellm_caching()  # must not raise


class TestCompletionMaxTokensPolicy:
    """Regression (LLM-033): completion() must not blanket-override the
    model config's max_output_tokens (applied by configure_kasal_llm)
    with a 4000 default. Explicit caller values still win; 4000 is only
    a last-resort cap when neither caller nor model config sets a budget."""

    def _mock_llm(self, max_tokens=None, max_completion_tokens=None):
        llm = MagicMock()
        llm.max_tokens = max_tokens
        llm.max_completion_tokens = max_completion_tokens
        return llm

    async def _run_completion(self, mock_llm, **kwargs):
        with (
            patch.object(
                LLMManager, "_get_group_id_from_context", return_value="group-1"
            ),
            patch.object(
                LLMManager,
                "configure_kasal_llm",
                new_callable=AsyncMock,
                return_value=mock_llm,
            ),
            patch(
                "src.services.llm.manager._run_llm_blocking",
                new_callable=AsyncMock,
                return_value="ok",
            ),
        ):
            await LLMManager.completion(
                messages=[{"role": "user", "content": "hello"}],
                model="test-model",
                **kwargs,
            )

    @pytest.mark.asyncio
    async def test_default_inherits_model_config_budget(self):
        llm = self._mock_llm(max_tokens=64000)
        await self._run_completion(llm)
        assert llm.max_tokens == 64000  # NOT clobbered to 4000

    @pytest.mark.asyncio
    async def test_default_respects_max_completion_tokens_only_models(self):
        # GPT-5-style configs set max_completion_tokens, not max_tokens
        llm = self._mock_llm(max_completion_tokens=32000)
        await self._run_completion(llm)
        assert llm.max_tokens is None  # no 4000 fallback forced in

    @pytest.mark.asyncio
    async def test_explicit_value_still_wins(self):
        llm = self._mock_llm(max_tokens=64000)
        await self._run_completion(llm, max_tokens=100)
        assert llm.max_tokens == 100

    @pytest.mark.asyncio
    async def test_last_resort_cap_when_nothing_configured(self):
        llm = self._mock_llm()
        await self._run_completion(llm)
        assert llm.max_tokens == 4000


class TestDedicatedLlmExecutor:
    """Perf (W5.1): blocking LLM calls must run on their OWN thread pool —
    asyncio's default executor (max ~32 workers, shared with every other
    to_thread caller) was a process-wide concurrency ceiling once a burst of
    slow ~300s LLM calls saturated it."""

    @pytest.mark.asyncio
    async def test_runs_on_dedicated_pool_and_propagates_contextvars(self):
        import contextvars
        import threading

        from src.services.llm.manager import _run_llm_blocking

        var = contextvars.ContextVar("kasal_llm_exec_test", default=None)
        var.set("ambient")
        seen = {}

        def blocking(arg):
            seen["thread"] = threading.current_thread().name
            seen["ctx"] = var.get()
            return f"done:{arg}"

        result = await _run_llm_blocking(blocking, "x")

        assert result == "done:x"
        # Dedicated pool, not the loop's shared default executor.
        assert seen["thread"].startswith("llm-call")
        # to_thread-equivalent semantics: ambient contextvars reach the call.
        assert seen["ctx"] == "ambient"
