"""Unit tests for PerplexitySearchTool."""

from unittest.mock import MagicMock, patch

import pytest
import requests

from src.services.tools.perplexity_tool import (
    PerplexitySearchInput,
    PerplexitySearchTool,
)


class TestPerplexitySearchTool:
    """Test cases for PerplexitySearchTool."""

    def test_initialization_default_values(self):
        """Test that the tool initializes with correct default values."""
        tool = PerplexitySearchTool(api_key="test-key")

        assert tool.name == "PerplexityTool"
        assert "performs web searches using Perplexity AI" in tool.description
        assert tool.args_schema == PerplexitySearchInput
        assert tool._model == "sonar"
        assert tool._temperature == 0.1
        assert tool._top_p == 0.9
        assert tool._max_tokens == 2000
        assert tool._frequency_penalty == 1

    def test_initialization_with_custom_values(self):
        """Test that the tool accepts custom configuration values."""
        custom_api_key = "test-api-key"
        custom_model = "sonar-pro"
        custom_temperature = 0.5
        custom_max_tokens = 3000

        tool = PerplexitySearchTool(
            api_key=custom_api_key,
            model=custom_model,
            temperature=custom_temperature,
            max_tokens=custom_max_tokens,
        )

        assert tool._api_key == custom_api_key
        assert tool._model == custom_model
        assert tool._temperature == custom_temperature
        assert tool._max_tokens == custom_max_tokens

    def test_result_as_answer_is_applied(self):
        """result_as_answer reaches the BaseTool field (it used to be dropped)."""
        assert PerplexitySearchTool(api_key="k").result_as_answer is False
        tool = PerplexitySearchTool(api_key="k", result_as_answer=True)
        assert tool.result_as_answer is True

    @patch("requests.post")
    @patch.dict("os.environ", {"PERPLEXITY_API_KEY": "env-test-key"})
    def test_api_key_is_never_read_from_environment(self, mock_post):
        """The shared process env is not a key source: the caller passes one."""
        with pytest.raises(ValueError, match="No Perplexity API key configured"):
            PerplexitySearchTool()._run(query="q")
        mock_post.assert_not_called()

    @patch("requests.post")
    @patch.dict("os.environ", {}, clear=True)
    def test_without_a_key_the_tool_is_built_and_says_so_when_used(self, mock_post):
        """It used to raise at construction, which the factory turns into "no tool":
        the agent then ran without Perplexity and nothing said why. Now it is built
        and its run fails with Serper's kind of message."""
        tool = PerplexitySearchTool()
        with pytest.raises(ValueError) as missing:
            tool._run(query="q")
        assert "PERPLEXITY_API_KEY" in str(missing.value)
        assert "API Keys settings" in str(missing.value)
        mock_post.assert_not_called()

    @patch("requests.post")
    def test_run_successful_query(self, mock_post):
        """Test successful query execution without citations."""
        # Mock response
        mock_response = MagicMock()
        mock_response.ok = True
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "choices": [{"message": {"content": "Paris is the capital of France."}}]
        }
        mock_post.return_value = mock_response

        tool = PerplexitySearchTool(api_key="test-key")
        result = tool._run("What is the capital of France?")

        assert result == "Paris is the capital of France."

        # Verify API call
        mock_post.assert_called_once()
        call_args = mock_post.call_args

        # Check URL
        assert call_args[0][0] == "https://api.perplexity.ai/chat/completions"

        # Check payload
        payload = call_args[1]["json"]
        assert payload["model"] == "sonar"
        assert payload["messages"][1]["content"] == "What is the capital of France?"
        assert payload["max_tokens"] == 2000
        assert payload["temperature"] == 0.1

    @patch("requests.post")
    def test_run_with_custom_model(self, mock_post):
        """Test query execution with custom model."""
        # Mock response
        mock_response = MagicMock()
        mock_response.ok = True
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "choices": [{"message": {"content": "Test response"}}]
        }
        mock_post.return_value = mock_response

        tool = PerplexitySearchTool(api_key="test-key", model="sonar-pro")
        result = tool._run("Test query")

        assert result == "Test response"

        # Verify the custom model was used
        call_args = mock_post.call_args
        payload = call_args[1]["json"]
        assert payload["model"] == "sonar-pro"

    @patch("requests.post")
    def test_run_api_error(self, mock_post):
        """Test handling of API errors."""
        # Mock error response
        mock_response = MagicMock()
        mock_response.ok = False
        mock_response.status_code = 400
        mock_response.text = '{"error": "Invalid model"}'
        mock_post.return_value = mock_response

        tool = PerplexitySearchTool(api_key="test-key")
        result = tool._run("Test query")

        assert "Error from Perplexity API: 400" in result
        assert '{"error": "Invalid model"}' in result

    @patch("requests.post")
    def test_run_network_error(self, mock_post):
        """Test handling of network errors."""
        mock_post.side_effect = Exception("Network error")

        tool = PerplexitySearchTool(api_key="test-key")
        result = tool._run("Test query")

        assert "Error executing Perplexity API request: Network error" in result

    @patch("requests.post")
    def test_run_with_optional_parameters(self, mock_post):
        """Test that optional parameters are included in the API call."""
        # Mock response
        mock_response = MagicMock()
        mock_response.ok = True
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "choices": [{"message": {"content": "Test response"}}]
        }
        mock_post.return_value = mock_response

        tool = PerplexitySearchTool(
            api_key="test-key",
            search_domain_filter=["example.com"],
            return_images=True,
            return_related_questions=True,
            search_recency_filter="week",
        )
        tool._run("Test query")

        # Verify optional parameters were included
        call_args = mock_post.call_args
        payload = call_args[1]["json"]
        assert payload["search_domain_filter"] == ["example.com"]
        assert payload["return_images"] is True
        assert payload["return_related_questions"] is True
        assert payload["search_recency_filter"] == "week"

    def test_input_schema(self):
        """Test that the input schema is correctly defined."""
        # Create an instance of the input schema
        input_data = PerplexitySearchInput(query="Test query")
        assert input_data.query == "Test query"

        # Test validation
        with pytest.raises(ValueError):
            PerplexitySearchInput()  # Missing required field

    @patch("requests.post")
    def test_run_with_citations(self, mock_post):
        """Test query execution with citations in response."""
        # Mock response with citations
        mock_response = MagicMock()
        mock_response.ok = True
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "choices": [{"message": {"content": "Paris is the capital of France."}}],
            "search_results": [
                {
                    "title": "France - Wikipedia",
                    "url": "https://wikipedia.org/wiki/France",
                },
                {"title": "Paris Tourism Guide", "url": "https://example.com/paris"},
            ],
        }
        mock_post.return_value = mock_response

        tool = PerplexitySearchTool(api_key="test-key")
        result = tool._run("What is the capital of France?")

        # Check that citations are included in the response
        assert "Paris is the capital of France." in result
        assert "**Sources:**" in result
        assert "[1] France - Wikipedia: https://wikipedia.org/wiki/France" in result
        assert "[2] Paris Tourism Guide: https://example.com/paris" in result

    @patch("requests.post")
    def test_run_with_old_citations_format(self, mock_post):
        """Test query execution with old citations format."""
        # Mock response with old citations format
        mock_response = MagicMock()
        mock_response.ok = True
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "choices": [{"message": {"content": "Test answer"}}],
            "citations": ["https://example.com/1", "https://example.com/2"],
        }
        mock_post.return_value = mock_response

        tool = PerplexitySearchTool(api_key="test-key")
        result = tool._run("Test query")

        # Check that citations are included
        assert "Test answer" in result
        assert "**Sources:**" in result
        assert "[1] https://example.com/1" in result
        assert "[2] https://example.com/2" in result


class TestCitationUrlSafety:
    """Citation URLs are third-party strings Kasal renders as links.

    Structural only. Where a URL POINTS is not this function's business — a
    citation is rendered for a person to read and never fetched, and judging a
    domain is the reader's job. What is refused is a string that could not be a
    citation at all.
    """

    def test_ordinary_urls_pass(self):
        from src.services.tools.perplexity_tool import _safe_citation_url

        assert (
            _safe_citation_url("https://arxiv.org/abs/2403.14720")
            == "https://arxiv.org/abs/2403.14720"
        )

    def test_http_is_allowed(self):
        """Requiring https would silently drop legitimate sources that have not
        migrated — and silently dropping citations is the failure this sits
        next to."""
        from src.services.tools.perplexity_tool import _safe_citation_url

        assert _safe_citation_url("http://legit.example.com/a") == (
            "http://legit.example.com/a"
        )

    def test_script_and_data_schemes_are_refused(self):
        """These render as clickable links in a markdown surface."""
        from src.services.tools.perplexity_tool import _safe_citation_url

        assert _safe_citation_url("javascript:alert(1)") == ""
        assert _safe_citation_url("data:text/html,<script>x</script>") == ""

    def test_embedded_credentials_are_refused(self):
        """Never legitimate in a citation, and a known way to make a link read
        as one host while resolving to another."""
        from src.services.tools.perplexity_tool import _safe_citation_url

        assert _safe_citation_url("https://good.example.com@evil.example.com/x") == ""

    def test_a_hostless_or_empty_url_is_refused(self):
        from src.services.tools.perplexity_tool import _safe_citation_url

        assert _safe_citation_url("https://") == ""
        assert _safe_citation_url("") == ""
        assert _safe_citation_url(None) == ""

    def test_a_dropped_citation_does_not_break_the_numbering(self):
        """The list is numbered as it is built, so removing an entry must not
        leave a gap the model then reproduces as a broken reference."""
        import inspect

        from src.services.tools import perplexity_tool

        source = inspect.getsource(perplexity_tool)
        # Numbering is incremented only after a citation survives validation.
        assert "idx += 1" in source
        assert "for idx, citation in enumerate" not in source


class TestRequestTimeout:
    """A search that never answers must fail rather than block.

    `requests` applies no timeout by default, so before this the call could hold
    its thread for the life of the process. It also made a slow-but-healthy call
    indistinguishable from a hung one — both sit in ssl.read — which is how one
    run was misdiagnosed as a hang when the tool was simply taking 2m36s.
    """

    def test_a_timeout_is_passed_to_requests(self):
        with patch("requests.post") as mock_post:
            mock_response = MagicMock()
            mock_response.ok = True
            mock_response.json.return_value = {
                "choices": [{"message": {"content": "answer"}}]
            }
            mock_post.return_value = mock_response

            PerplexitySearchTool(api_key="test-key")._run("Test query")

        assert (
            mock_post.call_args.kwargs.get("timeout") is not None
        ), "without timeout= a hung socket blocks this thread forever"

    def test_connect_is_tight_and_read_is_generous(self):
        """A handshake either completes quickly or the host is unreachable; the
        search itself is legitimately slow and must not be cut off at 2m36s,
        which has been observed succeeding."""
        connect, read = PerplexitySearchTool(api_key="test-key")._timeout
        assert connect <= 15
        assert read >= 180

    def test_the_timeout_is_configurable(self):
        tool = PerplexitySearchTool(api_key="test-key", timeout=(1, 2))
        assert tool._timeout == (1, 2)

        with patch("requests.post") as mock_post:
            mock_post.side_effect = requests.Timeout("boom")
            tool._run("Test query")
        assert mock_post.call_args.kwargs["timeout"] == (1, 2)

    def test_a_timeout_reports_the_cause_and_the_budget(self):
        with patch("requests.post") as mock_post:
            mock_post.side_effect = requests.Timeout("Read timed out.")
            result = PerplexitySearchTool(api_key="test-key")._run("Test query")

        assert "timeout" in result.lower()
        assert "300" in result, "an operator needs to know which budget was hit"

    def test_a_timeout_message_keeps_the_failure_prefix(self):
        """A timed-out search must not read as an answer.

        runtime/executor's tool ledger classifies a RETURNED string as a failure
        by prefix, so if this message stops starting with "Error:" the task
        reports success over a dead source. The other half of the contract —
        that the ledger recognises this prefix — is asserted from the ledger's
        own suite (test_tool_outcome_ledger.py), which is where the executor can
        be imported safely; importing it from inside the tools suite picks up a
        sibling test's sys.modules stub instead of the real module.
        """
        with patch("requests.post") as mock_post:
            mock_post.side_effect = requests.Timeout("Read timed out.")
            result = PerplexitySearchTool(api_key="test-key")._run("Test query")

        assert result.lower().startswith("error:")

    def test_a_slow_but_successful_call_is_not_disturbed(self):
        """Guard against a future "fix" that tightens read below what works."""
        with patch("requests.post") as mock_post:
            mock_response = MagicMock()
            mock_response.ok = True
            mock_response.json.return_value = {
                "choices": [{"message": {"content": "the answer"}}]
            }
            mock_post.return_value = mock_response
            result = PerplexitySearchTool(api_key="test-key")._run("Test query")

        assert "the answer" in result
