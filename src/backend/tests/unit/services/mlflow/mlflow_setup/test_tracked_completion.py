"""The litellm.completion wrapper configure_mlflow_in_subprocess installs."""

import sys
from unittest.mock import MagicMock, patch

import pytest

from .support import install_tracked_completion, llm_response, logged, span_mlflow


class TestTrackedCompletion:
    """The litellm.completion wrapper configure_mlflow_in_subprocess installs.

    These drive the wrapper the function really installs; they used to drive a
    hand-copied replica of it, which could not notice the real one changing.
    """

    async def _call(self, original, mlflow=None, **kwargs):
        tracked, _, log = await install_tracked_completion(original)
        with patch.dict(sys.modules, {"mlflow": mlflow or span_mlflow()}):
            result = tracked(model="test-model", messages=[], **kwargs)
        return result, log

    async def test_it_is_installed_and_passes_calls_through(self):
        response = llm_response("LLM response")
        original = MagicMock(return_value=response)
        tracked, result, _ = await install_tracked_completion(original)
        assert result.enabled is True
        with patch.dict(sys.modules, {"mlflow": span_mlflow("trace-exec-1")}):
            out = tracked(model="test-model", messages=[{"role": "user"}])
        assert out is response
        original.assert_called_once_with(
            model="test-model", messages=[{"role": "user"}]
        )

    async def test_an_ok_response_is_logged_as_ok(self):
        response = llm_response("The answer")
        result, log = await self._call(
            MagicMock(return_value=response), span_mlflow("tr-1")
        )
        assert result is response
        assert "LLM Response OK" in logged(log, "info")

    async def test_a_none_result_is_logged(self):
        result, log = await self._call(MagicMock(return_value=None))
        assert result is None
        assert "LLM Response is None" in logged(log, "error")

    async def test_empty_choices_are_logged(self):
        response = MagicMock()
        response.choices = []
        result, log = await self._call(MagicMock(return_value=response))
        assert result is response
        assert "'choices' is empty" in logged(log, "error")

    async def test_missing_choices_are_logged(self):
        response = MagicMock()
        response.choices = None
        result, log = await self._call(MagicMock(return_value=response))
        assert result is response
        assert "has no 'choices'" in logged(log, "error")

    async def test_empty_content_logs_the_reasoning(self):
        response = llm_response("", reasoning="Some deep reasoning here")
        result, log = await self._call(MagicMock(return_value=response))
        assert result is response
        assert "content is None/empty" in logged(log, "error")
        assert "reasoning_content: Some deep reasoning here" in logged(log, "info")

    async def test_a_choice_without_a_message_is_logged(self):
        response = MagicMock()
        response.choices = [MagicMock(message=None)]
        result, log = await self._call(MagicMock(return_value=response))
        assert result is response
        assert "choice has no 'message'" in logged(log, "error")

    async def test_an_mlflow_span_error_falls_back_to_one_plain_call(self):
        response = llm_response("fallback result")
        original = MagicMock(return_value=response)
        mlflow = span_mlflow(span_error=RuntimeError("mlflow span error"))
        result, log = await self._call(original, mlflow)
        assert result is response
        original.assert_called_once()
        assert "Fallback MLflow span failed" in logged(log, "warning")

    async def test_any_other_span_error_is_raised(self):
        mlflow = span_mlflow(span_error=ValueError("connection refused"))
        with pytest.raises(ValueError, match="connection refused"):
            await self._call(MagicMock(return_value=MagicMock()), mlflow)

    async def test_an_llm_error_is_logged_and_raised(self):
        tracked, _, log = await install_tracked_completion(
            MagicMock(side_effect=RuntimeError("LLM unavailable"))
        )
        with patch.dict(sys.modules, {"mlflow": span_mlflow()}):
            with pytest.raises(RuntimeError, match="LLM unavailable"):
                tracked(model="test-model", messages=[])
        assert "LiteLLM call FAILED" in logged(log, "error")

    async def test_an_llm_error_naming_a_span_is_raised_after_one_call(self):
        """The model is called once: its own error is never read as a span error."""
        original = MagicMock(side_effect=RuntimeError("span limit exceeded upstream"))
        tracked, _, _ = await install_tracked_completion(original)
        with patch.dict(sys.modules, {"mlflow": span_mlflow()}):
            with pytest.raises(RuntimeError, match="span limit"):
                tracked(model="test-model", messages=[])
        original.assert_called_once()

    async def test_a_span_that_fails_to_close_keeps_the_one_result(self):
        response = llm_response("kept")
        original = MagicMock(return_value=response)
        mlflow = span_mlflow()
        mlflow.start_span.return_value.__exit__.side_effect = RuntimeError(
            "export failed"
        )
        result, log = await self._call(original, mlflow)
        assert result is response
        original.assert_called_once()
        assert "Fallback MLflow span failed" in logged(log, "warning")
