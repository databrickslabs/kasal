"""extract_final_answer and get_model_context_limits: dict, raw and fallback branches."""

import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest


class TestExtractFinalAnswerExtended:
    """Additional tests for extract_final_answer covering missed branches."""

    def test_dict_result_with_content_key(self):
        """Test first_result is a dict with 'content' key (not wrapped in list)."""
        from src.services.flow_builder.modules.flow_methods import extract_final_answer

        results = [{"content": "Final Answer: The dict answer"}]
        result = extract_final_answer(results)
        assert result == "The dict answer"

    def test_dict_result_with_content_no_final_answer(self):
        """Test dict content without Final Answer marker returns full content."""
        from src.services.flow_builder.modules.flow_methods import extract_final_answer

        results = [{"content": "Plain content no marker here"}]
        result = extract_final_answer(results)
        assert result == "Plain content no marker here"

    def test_object_with_raw_attribute(self):
        """Test first_result has 'raw' attribute."""
        from src.services.flow_builder.modules.flow_methods import extract_final_answer

        mock_obj = MagicMock()
        mock_obj.raw = "Final Answer: Raw object answer"
        # Make it NOT a list or dict
        type(mock_obj).__getitem__ = MagicMock(side_effect=TypeError)

        results = [mock_obj]
        result = extract_final_answer(results)
        assert result == "Raw object answer"

    def test_object_with_raw_attribute_no_marker(self):
        """Test first_result with raw but no Final Answer marker."""
        from src.services.flow_builder.modules.flow_methods import extract_final_answer

        mock_obj = MagicMock()
        mock_obj.raw = "Just raw content"
        results = [mock_obj]
        result = extract_final_answer(results)
        assert result == "Just raw content"

    def test_object_with_empty_raw_falls_to_str(self):
        """Test first_result has falsy raw falls back to str()."""
        from src.services.flow_builder.modules.flow_methods import extract_final_answer

        mock_obj = MagicMock()
        mock_obj.raw = None
        # No content key, no raw content
        del mock_obj.__class__.__getitem__
        results = [mock_obj]
        # Should not raise
        result = extract_final_answer(results)
        assert isinstance(result, str)

    def test_list_with_strings_in_nested(self):
        """Test list containing non-dict items falls back to str concatenation."""
        from src.services.flow_builder.modules.flow_methods import extract_final_answer

        results = [["string1", "string2"]]
        result = extract_final_answer(results)
        assert "string1" in result
        assert "string2" in result

    def test_nested_list_item_with_final_answer_no_colon(self):
        """Test nested list item with 'Final Answer' without colon."""
        from src.services.flow_builder.modules.flow_methods import extract_final_answer

        results = [[{"content": "Thinking...\nFinal Answer\nThe actual answer"}]]
        result = extract_final_answer(results)
        assert "actual answer" in result

    def test_string_result_with_final_answer_no_colon(self):
        """Test string with 'Final Answer' marker but no colon."""
        from src.services.flow_builder.modules.flow_methods import extract_final_answer

        results = ["Thinking...\nFinal Answer\nAnswer without colon"]
        result = extract_final_answer(results)
        assert "Answer without colon" in result

    def test_fallback_to_string_conversion(self):
        """Test fallback path that converts to str."""
        from src.services.flow_builder.modules.flow_methods import extract_final_answer

        class NoRawNoContent:
            pass

        results = [NoRawNoContent()]
        result = extract_final_answer(results)
        assert isinstance(result, str)

    def test_results_direct_string_input(self):
        """Test results passed as a plain string is handled (returns first char as content)."""
        from src.services.flow_builder.modules.flow_methods import extract_final_answer

        # When results is a plain string, results[0] = first character
        # This tests the fallback str() path
        result = extract_final_answer("X")
        assert isinstance(result, str)
        assert result == "X"


class TestGetModelContextLimitsExtended:
    """Additional tests covering model config with actual values."""

    @pytest.mark.asyncio
    async def test_returns_config_values_when_found(self):
        """Test actual context window and max_output values are returned."""
        from src.services.flow_builder.modules.flow_methods import (
            get_model_context_limits,
        )

        mock_agent = MagicMock()
        mock_agent.llm = "gpt-4"

        mock_group_context = MagicMock()
        mock_group_context.primary_group_id = str(uuid.uuid4())

        mock_model_config = MagicMock()
        mock_model_config.context_window = 32000
        mock_model_config.max_output_tokens = 8000

        with (
            patch("src.db.session.routed_scoped_session") as mock_session,
            patch("src.services.settings.models.ModelConfigService") as mock_svc_cls,
        ):
            mock_session_instance = AsyncMock()
            mock_session.return_value.__aenter__ = AsyncMock(
                return_value=mock_session_instance
            )
            mock_session.return_value.__aexit__ = AsyncMock(return_value=False)

            mock_svc = MagicMock()
            mock_svc.find_by_key = AsyncMock(return_value=mock_model_config)
            mock_svc_cls.return_value = mock_svc

            context_window, max_output = await get_model_context_limits(
                mock_agent, mock_group_context
            )
            assert context_window == 32000
            assert max_output == 8000

    @pytest.mark.asyncio
    async def test_returns_defaults_when_config_values_are_zero(self):
        """Test default returned when config has falsy context_window."""
        from src.services.flow_builder.modules.flow_methods import (
            get_model_context_limits,
        )

        mock_agent = MagicMock()
        mock_agent.llm = "unknown-model"

        mock_group_context = MagicMock()
        mock_group_context.primary_group_id = str(uuid.uuid4())

        mock_model_config = MagicMock()
        mock_model_config.context_window = 0  # Falsy
        mock_model_config.max_output_tokens = None  # Falsy

        with (
            patch("src.db.session.routed_scoped_session") as mock_session,
            patch("src.services.settings.models.ModelConfigService") as mock_svc_cls,
        ):
            mock_session.return_value.__aenter__ = AsyncMock(return_value=MagicMock())
            mock_session.return_value.__aexit__ = AsyncMock(return_value=False)

            mock_svc = MagicMock()
            mock_svc.find_by_key = AsyncMock(return_value=mock_model_config)
            mock_svc_cls.return_value = mock_svc

            context_window, max_output = await get_model_context_limits(
                mock_agent, mock_group_context
            )
            # Falls back to defaults when values are falsy
            assert context_window == 128000
            assert max_output == 16000

    @pytest.mark.asyncio
    async def test_llm_with_unknown_type_returns_defaults(self):
        """Test LLM object without model attr returns defaults."""
        from src.services.flow_builder.modules.flow_methods import (
            get_model_context_limits,
        )

        mock_agent = MagicMock()
        mock_llm = MagicMock(spec=[])  # No attributes
        del mock_llm.__str__  # not a string

        # Create a plain object with no 'model' attr
        class UnknownLLM:
            pass

        mock_agent.llm = UnknownLLM()

        context_window, max_output = await get_model_context_limits(mock_agent, None)
        assert context_window == 128000
        assert max_output == 16000
