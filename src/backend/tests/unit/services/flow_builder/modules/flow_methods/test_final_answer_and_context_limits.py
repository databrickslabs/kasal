"""extract_final_answer and get_model_context_limits: result shapes and model limit lookup."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.flow_builder.modules.flow_methods import (
    extract_final_answer,
    get_model_context_limits,
)


class TestExtractFinalAnswer:

    def test_empty_results(self):
        assert extract_final_answer([]) == ""
        assert extract_final_answer(None) == ""

    def test_string_result_with_final_answer(self):
        result = extract_final_answer(["The answer is 42. Final Answer: 42"])
        assert result == "42"

    def test_string_result_without_final_answer(self):
        result = extract_final_answer(["Just a plain answer"])
        assert result == "Just a plain answer"

    def test_dict_result_with_content(self):
        result = extract_final_answer([{"content": "My answer Final Answer: win"}])
        assert "win" in result

    def test_raw_attribute_result(self):
        obj = MagicMock()
        obj.raw = "Raw output Final Answer: the raw one"
        result = extract_final_answer([obj])
        assert "the raw one" in result

    def test_list_of_dicts_result(self):
        items = [{"content": "result 1"}, {"content": "result 2"}]
        result = extract_final_answer([items])
        assert "result 1" in result or "result 2" in result

    def test_list_of_mixed_items(self):
        items = [{"content": "item Final Answer: answer1"}, "plain string"]
        result = extract_final_answer([items])
        assert result  # Should not be empty

    def test_fallback_to_str(self):
        class WeirdObj:
            def __str__(self):
                return "weird object"

        result = extract_final_answer([WeirdObj()])
        assert result == "weird object"

    def test_string_final_answer_no_colon(self):
        """'Final Answer' without colon (edge case)."""
        result = extract_final_answer(["Some text Final Answer the thing"])
        assert result  # some result returned

    def test_list_content_without_final_answer(self):
        items = [{"content": "just content"}, {"content": "more content"}]
        result = extract_final_answer([items])
        assert "just content" in result or "more content" in result


class TestGetModelContextLimits:

    @pytest.mark.asyncio
    async def test_no_llm_returns_defaults(self):
        agent = MagicMock(spec=[])  # no llm attr
        ctx, max_out = await get_model_context_limits(agent, None)
        assert ctx == 128000
        assert max_out == 16000

    @pytest.mark.asyncio
    async def test_llm_string(self):
        agent = MagicMock()
        agent.llm = "gpt-4o"
        # no group_id → should return defaults
        ctx, max_out = await get_model_context_limits(agent, None)
        assert ctx == 128000

    @pytest.mark.asyncio
    async def test_llm_with_model_attr(self):
        agent = MagicMock()
        agent.llm = MagicMock()
        agent.llm.model = "claude-3"
        ctx, max_out = await get_model_context_limits(agent, None)
        assert ctx == 128000  # default because no group_id

    @pytest.mark.asyncio
    async def test_llm_unknown_type_returns_defaults(self):
        agent = MagicMock()
        agent.llm = 12345  # not str, no .model attr
        ctx, max_out = await get_model_context_limits(agent, None)
        assert ctx == 128000

    @pytest.mark.asyncio
    async def test_with_group_id_model_found(self):
        agent = MagicMock()
        agent.llm = "my-model"

        group_ctx = MagicMock()
        group_ctx.primary_group_id = "g1"

        mock_config = MagicMock()
        mock_config.context_window = 65536
        mock_config.max_output_tokens = 8192

        mock_session_ctx = MagicMock()
        mock_session = AsyncMock()
        mock_session_ctx.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session_ctx.__aexit__ = AsyncMock(return_value=False)

        with (
            patch(
                "src.db.session.routed_scoped_session", return_value=mock_session_ctx
            ),
            patch("src.services.settings.models.ModelConfigService") as MockMCS,
        ):
            mcs_instance = MagicMock()
            mcs_instance.find_by_key = AsyncMock(return_value=mock_config)
            MockMCS.return_value = mcs_instance

            ctx, max_out = await get_model_context_limits(agent, group_ctx)

        assert ctx == 65536
        assert max_out == 8192

    @pytest.mark.asyncio
    async def test_with_group_id_model_not_found(self):
        agent = MagicMock()
        agent.llm = "unknown-model"

        group_ctx = MagicMock()
        group_ctx.primary_group_id = "g1"

        mock_session_ctx = MagicMock()
        mock_session = AsyncMock()
        mock_session_ctx.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session_ctx.__aexit__ = AsyncMock(return_value=False)

        with (
            patch(
                "src.db.session.routed_scoped_session", return_value=mock_session_ctx
            ),
            patch("src.services.settings.models.ModelConfigService") as MockMCS,
        ):
            mcs_instance = MagicMock()
            mcs_instance.find_by_key = AsyncMock(return_value=None)
            MockMCS.return_value = mcs_instance

            ctx, max_out = await get_model_context_limits(agent, group_ctx)

        assert ctx == 128000
        assert max_out == 16000

    @pytest.mark.asyncio
    async def test_group_ids_list(self):
        agent = MagicMock()
        agent.llm = "model"

        group_ctx = MagicMock(spec=["group_ids"])
        group_ctx.group_ids = ["g1", "g2"]

        ctx, max_out = await get_model_context_limits(agent, group_ctx)
        # No primary_group_id, group_ids available but no session, defaults returned
        assert ctx == 128000

    @pytest.mark.asyncio
    async def test_exception_returns_defaults(self):
        agent = MagicMock()
        agent.llm = "model"

        group_ctx = MagicMock()
        group_ctx.primary_group_id = "g1"

        fail_ctx = MagicMock()
        fail_ctx.__aenter__ = AsyncMock(side_effect=Exception("session err"))
        fail_ctx.__aexit__ = AsyncMock(return_value=False)

        with patch("src.db.session.routed_scoped_session", return_value=fail_ctx):
            ctx, max_out = await get_model_context_limits(agent, group_ctx)

        assert ctx == 128000
        assert max_out == 16000
