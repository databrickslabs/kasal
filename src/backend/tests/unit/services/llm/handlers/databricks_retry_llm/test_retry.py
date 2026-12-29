"""Retry, token refresh and call behaviour of DatabricksRetryLLM."""

import logging
from unittest.mock import MagicMock, patch

import pytest

from src.core.llm.transport import LLM
from src.services.llm.handlers.databricks_retry_llm import DatabricksRetryLLM


class TestDatabricksRetryLLMRetryLogic:
    """Test suite for DatabricksRetryLLM retry logic paths."""

    @patch.object(DatabricksRetryLLM, "_get_crew_logger")
    def test_call_retries_on_rate_limit_error(self, mock_crew_log):
        """Verify rate limit errors trigger retries with longer backoff."""
        mock_crew_log.return_value = MagicMock()

        with patch("litellm.request_timeout", 120.0):
            llm = DatabricksRetryLLM(model="databricks/test-model")

        # First call raises rate limit, second succeeds
        with patch.object(
            LLM,
            "call",
            side_effect=[
                Exception("RateLimitError: too many requests"),
                "Success after rate limit",
            ],
        ):
            with patch(
                "src.services.llm.handlers.databricks_retry_llm._time_mod"
            ) as mock_time:
                result = llm.call([{"role": "user", "content": "test"}])

        assert result == "Success after rate limit"
        # Should use rate limit backoff (30s base)
        mock_time.sleep.assert_called_once()
        assert mock_time.sleep.call_args[0][0] == 30.0

    @patch.object(DatabricksRetryLLM, "_get_crew_logger")
    def test_call_exhausts_retries_on_persistent_errors(self, mock_crew_log):
        """Verify retry exhaustion raises the last error."""
        mock_crew_log.return_value = MagicMock()

        with patch("litellm.request_timeout", 120.0):
            llm = DatabricksRetryLLM(model="databricks/test-model")

        test_error = Exception("Connection timeout")
        with patch.object(LLM, "call", side_effect=test_error):
            with patch("src.services.llm.handlers.databricks_retry_llm._time_mod"):
                with pytest.raises(Exception) as exc_info:
                    llm.call([{"role": "user", "content": "test"}])

        assert str(exc_info.value) == "Connection timeout"

    @pytest.fixture
    def mock_retry_llm(self):
        """Create a mock DatabricksRetryLLM with minimal setup."""
        llm = MagicMock(spec=DatabricksRetryLLM)
        llm._original_model_name = "test-model"
        # Bind instance methods
        llm._is_rate_limit_error = DatabricksRetryLLM._is_rate_limit_error.__get__(llm)
        llm._is_retryable_error = DatabricksRetryLLM._is_retryable_error.__get__(llm)
        llm._get_backoff_time = DatabricksRetryLLM._get_backoff_time.__get__(llm)
        llm._get_max_retries = DatabricksRetryLLM._get_max_retries.__get__(llm)
        # Set class constants
        llm.INITIAL_BACKOFF = 1.0
        llm.RATE_LIMIT_INITIAL_BACKOFF = 30.0
        llm.RATE_LIMIT_MAX_BACKOFF = 120.0
        llm.MAX_RETRIES = 3
        llm.RATE_LIMIT_MAX_RETRIES = 5
        return llm

    def test_is_rate_limit_error_detection(self, mock_retry_llm):
        """Verify rate limit error detection works for various error strings."""
        assert mock_retry_llm._is_rate_limit_error("rate limit exceeded") is True
        assert mock_retry_llm._is_rate_limit_error("too many requests") is True
        assert mock_retry_llm._is_rate_limit_error("error 429") is True
        assert mock_retry_llm._is_rate_limit_error("ratelimit") is True
        assert mock_retry_llm._is_rate_limit_error("connection timeout") is False

    def test_is_retryable_error_detection(self, mock_retry_llm):
        """Verify retryable error detection."""
        assert mock_retry_llm._is_retryable_error("timeout") is True
        assert mock_retry_llm._is_retryable_error("connection error") is True
        assert mock_retry_llm._is_retryable_error("503 service unavailable") is True
        assert mock_retry_llm._is_retryable_error("invalid api key") is False

        # Databricks model-serving 5xx: litellm maps an upstream 502/500 into an
        # InternalServerError whose string carries no numeric status code. These
        # are transient and MUST be retried (regression: were treated as fatal).
        db_internal = (
            "litellm.internalservererror: databricksexception - "
            '{"error_code":"internal_error","message":"the server received '
            'an invalid response from an upstream server."}'
        )
        assert mock_retry_llm._is_retryable_error(db_internal) is True
        assert mock_retry_llm._is_retryable_error("502 bad gateway") is True

        # Databricks capacity shedding: litellm.ServiceUnavailableError lowercases
        # WITHOUT a space and the payload has error_code TEMPORARILY_UNAVAILABLE
        # with no numeric status (seen on new FMAPI models like claude-fable-5).
        # Regression: was treated as fatal and failed crew generation instantly.
        db_capacity = (
            "litellm.serviceunavailableerror: databricksexception - "
            '{"error_code":"temporarily_unavailable","message":"databricks is '
            "unable to satisfy this request due to unexpected capacity "
            'constraints - we apologize for the inconvenience."}'
        )
        assert mock_retry_llm._is_retryable_error(db_capacity) is True

    def test_context_length_hint(self, mock_retry_llm):
        """A prompt-too-long / context-window error yields an actionable hint;
        anything else returns None (so normal errors aren't masked)."""
        mock_retry_llm._context_length_hint = (
            DatabricksRetryLLM._context_length_hint.__get__(mock_retry_llm)
        )
        too_long = (
            'litellm.badrequesterror: databricksexception - {"error_code":"bad_request",'
            '"message":"prompt is too long: 2523462 tokens > 1000000 maximum"}'
        )
        hint = mock_retry_llm._context_length_hint(too_long)
        assert hint is not None
        assert "context window" in hint.lower()
        assert mock_retry_llm._context_length_hint("some other error") is None

    def test_get_backoff_time_standard_errors(self, mock_retry_llm):
        """Verify standard backoff times for non-rate-limit errors."""
        assert mock_retry_llm._get_backoff_time(0, is_rate_limit=False) == 1.0
        assert mock_retry_llm._get_backoff_time(1, is_rate_limit=False) == 2.0
        assert mock_retry_llm._get_backoff_time(2, is_rate_limit=False) == 4.0

    def test_get_backoff_time_rate_limit_errors(self, mock_retry_llm):
        """Verify longer backoff times for rate limit errors."""
        assert mock_retry_llm._get_backoff_time(0, is_rate_limit=True) == 30.0
        assert mock_retry_llm._get_backoff_time(1, is_rate_limit=True) == 60.0
        assert (
            mock_retry_llm._get_backoff_time(2, is_rate_limit=True) == 120.0
        )  # capped

    def test_get_max_retries_by_error_type(self, mock_retry_llm):
        """Verify different max retries for different error types."""
        assert mock_retry_llm._get_max_retries(is_rate_limit=False) == 3
        assert mock_retry_llm._get_max_retries(is_rate_limit=True) == 5


class TestTryRefreshToken:
    """Cover _try_refresh_token paths (lines 465-499)."""

    @patch.object(DatabricksRetryLLM, "_get_crew_logger")
    def test_try_refresh_token_success(self, mock_crew_log):
        """_try_refresh_token sets api_key from auth context and returns True."""
        mock_log = MagicMock()
        mock_crew_log.return_value = mock_log

        with patch("litellm.request_timeout", 120.0):
            llm = DatabricksRetryLLM(model="databricks/test-model")
        llm.api_key = "old-token"

        mock_auth = MagicMock()
        mock_auth.token = "new-token"
        mock_auth.auth_method = "pat"
        mock_auth.renew = None  # a static PAT: no per-use renewal

        with patch(
            "src.utils.databricks_auth.get_auth_context", return_value=MagicMock()
        ):

            async def fake_auth(user_token=None):
                return mock_auth

            # Run in thread pool (no running loop)
            with patch("asyncio.get_running_loop", side_effect=RuntimeError("no loop")):
                with patch(
                    "src.services.tools.async_bridge.run_async_with_context",
                    return_value=mock_auth,
                ):
                    result = llm._try_refresh_token()
        assert result is True
        assert llm.api_key == "new-token"

    @patch.object(DatabricksRetryLLM, "_get_crew_logger")
    def test_try_refresh_token_no_new_token(self, mock_crew_log):
        """_try_refresh_token returns False when no new token available."""
        mock_crew_log.return_value = MagicMock()
        with patch("litellm.request_timeout", 120.0):
            llm = DatabricksRetryLLM(model="databricks/test-model")
        llm.api_key = "current-token"

        mock_auth = MagicMock()
        mock_auth.token = "current-token"  # same token
        mock_auth.renew = None

        with patch("asyncio.get_running_loop", side_effect=RuntimeError("no loop")):
            with patch(
                "src.services.tools.async_bridge.run_async_with_context",
                return_value=mock_auth,
            ):
                result = llm._try_refresh_token()
        assert result is False

    @patch.object(DatabricksRetryLLM, "_get_crew_logger")
    def test_try_refresh_token_exception_returns_false(self, mock_crew_log):
        """_try_refresh_token returns False when an exception occurs."""
        mock_crew_log.return_value = MagicMock()
        with patch("litellm.request_timeout", 120.0):
            llm = DatabricksRetryLLM(model="databricks/test-model")

        with patch("asyncio.get_running_loop", side_effect=RuntimeError("no loop")):
            with patch(
                "src.services.tools.async_bridge.run_async_with_context",
                side_effect=Exception("auth failed"),
            ):
                result = llm._try_refresh_token()
        assert result is False

    @patch.object(DatabricksRetryLLM, "_get_crew_logger")
    def test_try_refresh_token_with_running_loop(self, mock_crew_log):
        """A running loop on the caller's thread does not change the refresh: the
        lookup goes through the bounded bridge, never on the caller's loop."""
        mock_crew_log.return_value = MagicMock()
        with patch("litellm.request_timeout", 120.0):
            llm = DatabricksRetryLLM(model="databricks/test-model")
        llm.api_key = "old-token"

        mock_auth = MagicMock()
        mock_auth.token = "fresh-token"
        mock_auth.auth_method = "spn"
        mock_auth.renew = None

        mock_loop = MagicMock()
        mock_loop.is_running.return_value = True

        with patch("asyncio.get_running_loop", return_value=mock_loop):
            with patch(
                "src.services.tools.async_bridge.run_async_with_context",
                return_value=mock_auth,
            ) as bridge:
                result = llm._try_refresh_token()
        assert result is True
        assert llm.api_key == "fresh-token"
        assert bridge.call_args.kwargs["timeout"] == 15


class TestCallMethodMissingCoverage:
    """Cover additional call() paths."""

    @patch.object(DatabricksRetryLLM, "_get_crew_logger")
    def test_call_auth_error_triggers_token_refresh(self, mock_crew_log):
        """An auth error triggers _try_refresh_token and retries."""
        mock_log = MagicMock()
        mock_crew_log.return_value = mock_log
        with patch("litellm.request_timeout", 120.0):
            llm = DatabricksRetryLLM(model="databricks/test-model")

        # First call raises auth error, after refresh succeeds
        call_count = [0]

        def side_effect(*args, **kwargs):
            call_count[0] += 1
            if call_count[0] == 1:
                raise Exception("401 invalid access token")
            return "Success after refresh"

        with patch.object(LLM, "call", side_effect=side_effect):
            with patch.object(llm, "_try_refresh_token", return_value=True):
                result = llm.call([{"role": "user", "content": "test"}])

        assert result == "Success after refresh"

    @patch.object(DatabricksRetryLLM, "_get_crew_logger")
    def test_call_exhausted_retries_returns_empty(self, mock_crew_log):
        """When all retries exhausted with empty responses, returns empty string."""
        mock_crew_log.return_value = MagicMock()
        with patch("litellm.request_timeout", 120.0):
            llm = DatabricksRetryLLM(model="databricks/test-model")

        # Always return empty (3 retries = MAX_RETRIES)
        with patch.object(LLM, "call", return_value=""):
            with patch("src.services.llm.handlers.databricks_retry_llm._time_mod"):
                result = llm.call([{"role": "user", "content": "test"}])
        assert result == ""

    @patch.object(DatabricksRetryLLM, "_get_crew_logger")
    def test_call_non_retryable_error_no_auth_raises(self, mock_crew_log):
        """Non-retryable error without auth refresh reraises immediately."""
        mock_crew_log.return_value = MagicMock()
        with patch("litellm.request_timeout", 120.0):
            llm = DatabricksRetryLLM(model="databricks/test-model")

        with patch.object(LLM, "call", side_effect=ValueError("bad input")):
            with pytest.raises(ValueError, match="bad input"):
                llm.call([{"role": "user", "content": "test"}])


class TestDatabricksRetryLLMProperties:
    """Cover supports_function_calling, supports_stop_words, _get_crew_logger (lines 363, 372-384)."""

    @patch.object(DatabricksRetryLLM, "_get_crew_logger")
    def test_supports_function_calling_returns_true(self, mock_crew_log):
        """supports_function_calling always returns True."""
        mock_crew_log.return_value = MagicMock()
        with patch("litellm.request_timeout", 120.0):
            llm = DatabricksRetryLLM(model="databricks/test-model")
        assert llm.supports_function_calling() is True

    @patch.object(DatabricksRetryLLM, "_get_crew_logger")
    def test_supports_stop_words_false_for_gpt5(self, mock_crew_log):
        """supports_stop_words returns False for GPT-5 models."""
        mock_crew_log.return_value = MagicMock()
        with patch("litellm.request_timeout", 120.0):
            llm = DatabricksRetryLLM(model="databricks/databricks-gpt-5")
        assert llm.supports_stop_words() is False

    @patch.object(DatabricksRetryLLM, "_get_crew_logger")
    def test_supports_stop_words_for_non_gpt5(self, mock_crew_log):
        """supports_stop_words delegates to parent for non-GPT-5 models."""
        mock_crew_log.return_value = MagicMock()
        with patch("litellm.request_timeout", 120.0):
            llm = DatabricksRetryLLM(model="databricks/llama-model")
        # Should not raise; for non-GPT-5 models, delegates to parent
        result = llm.supports_stop_words()
        assert isinstance(result, bool)

    def test_get_crew_logger_uses_logger_manager(self):
        """_get_crew_logger returns LoggerManager crew logger."""
        from unittest.mock import MagicMock as MM

        mock_lm = MM()
        mock_crew = MM()
        mock_lm.crew = mock_crew

        with patch("src.core.logger.LoggerManager.get_instance", return_value=mock_lm):
            real_llm = object.__new__(DatabricksRetryLLM)
            real_llm._original_model_name = "databricks/test"
            result = DatabricksRetryLLM._get_crew_logger(real_llm)
        assert result is mock_crew

    def test_get_crew_logger_fallback_on_exception(self):
        """_get_crew_logger falls back to module logger if LoggerManager raises."""
        with patch("litellm.request_timeout", 120.0):
            llm_obj = object.__new__(DatabricksRetryLLM)
            llm_obj._original_model_name = "test"
            with patch(
                "src.core.logger.LoggerManager.get_instance",
                side_effect=Exception("boom"),
            ):
                result = DatabricksRetryLLM._get_crew_logger(llm_obj)
        # Falls back to module logger

        assert isinstance(result, logging.Logger)
