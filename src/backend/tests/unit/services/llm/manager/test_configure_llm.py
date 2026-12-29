"""LLMManager.configure_kasal_llm and get_llm, across providers."""

import os
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.llm.manager import LLMManager

from .support import make_model_config, patch_session_and_config


class TestConfigureCrewaiLlm:
    """Test configure_kasal_llm for each provider branch."""

    @pytest.mark.asyncio
    async def test_raises_without_group_id(self):
        with pytest.raises(ValueError, match="group_id is REQUIRED"):
            await LLMManager.configure_kasal_llm("test-model", "", None)

    @pytest.mark.asyncio
    async def test_raises_when_model_not_found(self):
        p_session, p_service = patch_session_and_config(None)
        with p_session, p_service:
            with pytest.raises(ValueError, match="not found in the database"):
                await LLMManager.configure_kasal_llm("missing-model", "group-1", None)

    @pytest.mark.asyncio
    async def test_deepseek_provider(self):
        """The model name goes out BARE.

        This asserted ``deepseek/deepseek-chat`` and so locked in a total
        outage: DeepSeek answered every single call with a 400 — "The supported
        API model names are deepseek-v4-pro or deepseek-v4-flash, but you passed
        deepseek/deepseek-v4-flash." The prefix was for litellm's router, which
        is not on this path, and ``LLM._split_provider_prefix`` strips a prefix
        only when it recognises it AND only when it is "openai", so "deepseek/"
        travelled to the wire intact. Nothing failed at build time; the models
        just looked like they had been discontinued.
        """
        config = make_model_config("deepseek-chat", "deepseek")
        p_session, p_service = patch_session_and_config(config)
        with (
            p_session,
            p_service,
            patch(
                "src.services.llm.manager.ApiKeysService.get_provider_api_key",
                new_callable=AsyncMock,
                return_value="ds-key",
            ),
            patch("src.services.llm.llm_builders.LLM") as MockLLM,
        ):
            await LLMManager.configure_kasal_llm("deepseek-chat", "group-1", 0.5)
            MockLLM.assert_called_once()
            call_kwargs = MockLLM.call_args[1]
            assert call_kwargs["model"] == "deepseek-chat"
            assert call_kwargs["api_key"] == "ds-key"
            assert call_kwargs["temperature"] == 0.5

    @pytest.mark.asyncio
    async def test_openai_provider(self):
        config = make_model_config("gpt-4o", "openai")
        p_session, p_service = patch_session_and_config(config)
        with (
            p_session,
            p_service,
            patch(
                "src.services.llm.manager.ApiKeysService.get_provider_api_key",
                new_callable=AsyncMock,
                return_value="sk-key",
            ),
            patch("src.services.llm.llm_builders.LLM") as MockLLM,
        ):
            await LLMManager.configure_kasal_llm("gpt-4o", "group-1", None)
            call_kwargs = MockLLM.call_args[1]
            assert call_kwargs["model"] == "gpt-4o"
            assert call_kwargs["api_key"] == "sk-key"

    @pytest.mark.asyncio
    async def test_openai_gpt5_omits_temperature(self):
        """A direct-OpenAI GPT-5 model must be built with NO `temperature`.

        This used to be handled by `additional_drop_params=["stop","temperature"]`,
        which the engine's LLM silently swallowed as an unused pydantic extra — so
        `temperature=0.7` was sent and OpenAI 400ed ("Only the default (1) is
        supported"). The param is now simply never set.
        """
        config = make_model_config("gpt-5", "openai", max_output_tokens=128000)
        p_session, p_service = patch_session_and_config(config)
        with (
            p_session,
            p_service,
            patch(
                "src.services.llm.manager.ApiKeysService.get_provider_api_key",
                new_callable=AsyncMock,
                return_value="sk-key",
            ),
            patch("src.services.llm.llm_builders.LLM") as MockLLM,
        ):
            await LLMManager.configure_kasal_llm("gpt-5", "group-1", 0.7)
            call_kwargs = MockLLM.call_args[1]
            assert call_kwargs["timeout"] == 300
            assert "temperature" not in call_kwargs
            assert "max_completion_tokens" in call_kwargs
            # litellm-only knobs must not be passed: the engine ignores them.
            assert "additional_drop_params" not in call_kwargs
            assert "drop_params" not in call_kwargs

    @pytest.mark.asyncio
    async def test_openai_non_reasoning_model_keeps_temperature(self):
        """The omission is targeted — an ordinary model still gets its temperature."""
        config = make_model_config("gpt-4o", "openai")
        p_session, p_service = patch_session_and_config(config)
        with (
            p_session,
            p_service,
            patch(
                "src.services.llm.manager.ApiKeysService.get_provider_api_key",
                new_callable=AsyncMock,
                return_value="sk-key",
            ),
            patch("src.services.llm.llm_builders.LLM") as MockLLM,
        ):
            await LLMManager.configure_kasal_llm("gpt-4o", "group-1", 0.3)
            assert MockLLM.call_args[1]["temperature"] == 0.3

    @pytest.mark.asyncio
    async def test_kimi_omits_temperature(self):
        """Kimi K2.x 400s on any temperature but 1, so the param is omitted."""
        config = make_model_config("kimi-k2.7-code", "kimi")
        p_session, p_service = patch_session_and_config(config)
        with (
            p_session,
            p_service,
            patch(
                "src.services.llm.manager.ApiKeysService.get_provider_api_key",
                new_callable=AsyncMock,
                return_value="kimi-key",
            ),
            patch("src.services.llm.llm_builders.LLM") as MockLLM,
        ):
            await LLMManager.configure_kasal_llm("kimi-k2.7-code", "group-1", 0.0)
            call_kwargs = MockLLM.call_args[1]
            assert "temperature" not in call_kwargs
            assert call_kwargs["model"] == "openai/kimi-k2.7-code"

    @pytest.mark.asyncio
    async def test_anthropic_provider(self):
        config = make_model_config("claude-3-5-sonnet-20241022", "anthropic")
        p_session, p_service = patch_session_and_config(config)
        with (
            p_session,
            p_service,
            patch(
                "src.services.llm.manager.ApiKeysService.get_provider_api_key",
                new_callable=AsyncMock,
                return_value="ant-key",
            ),
            patch("src.services.llm.llm_builders.LLM") as MockLLM,
        ):
            await LLMManager.configure_kasal_llm(
                "claude-3-5-sonnet-20241022", "group-1", 0.3
            )
            call_kwargs = MockLLM.call_args[1]
            assert call_kwargs["model"] == "anthropic/claude-3-5-sonnet-20241022"

    @pytest.mark.asyncio
    async def test_ollama_provider_normalizes_hyphen(self):
        config = make_model_config("llama3.2-latest", "ollama")
        p_session, p_service = patch_session_and_config(config)
        with (
            p_session,
            p_service,
            patch("src.services.llm.llm_builders.LLM") as MockLLM,
        ):
            await LLMManager.configure_kasal_llm("llama3.2-latest", "group-1", None)
            call_kwargs = MockLLM.call_args[1]
            # Hyphens should be replaced with colons for Ollama
            assert call_kwargs["model"] == "ollama/llama3.2:latest"

    @pytest.mark.asyncio
    async def test_databricks_standard_model(self):
        config = make_model_config(
            "databricks-llama-4-maverick", "databricks", max_output_tokens=8000
        )
        p_session, p_service = patch_session_and_config(config)

        mock_auth = MagicMock()
        mock_auth.token = "db-token"
        mock_auth.workspace_url = "https://example.com"
        mock_auth.auth_method = "PAT"

        with (
            p_session,
            p_service,
            patch(
                "src.utils.databricks_auth.get_auth_context",
                new_callable=AsyncMock,
                return_value=mock_auth,
            ),
            patch(
                "src.utils.user_context.UserContext.get_user_token",
                return_value="user-tok",
            ),
            patch(
                "src.services.llm.manager.DatabricksURLUtils.construct_serving_endpoints_url",
                return_value="https://example.com/serving-endpoints",
            ),
            patch("src.services.llm.llm_builders.DatabricksRetryLLM") as MockRetryLLM,
        ):
            await LLMManager.configure_kasal_llm(
                "databricks-llama-4-maverick", "group-1", 0.7
            )
            MockRetryLLM.assert_called_once()
            call_kwargs = MockRetryLLM.call_args[1]
            assert call_kwargs["model"] == "databricks/databricks-llama-4-maverick"
            assert call_kwargs["api_key"] == "db-token"
            assert call_kwargs["timeout"] == 297  # non-GPT-5

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "model_name",
        [
            "databricks-gpt-6-1-sol",
            "databricks-gpt-6-1-terra",
            "databricks-gpt-6-astra",
            "databricks-gpt-5-6-sol",
            "databricks-gpt-5-6-terra",
            "databricks-gpt-5-6-luna",
            "databricks-gpt-5-5-pro",
            "databricks-gpt-5-5",
            "databricks-gpt-5-4",
            "databricks-gpt-5-4-mini",
            "databricks-gpt-5-4-nano",
            "databricks-gpt-5-3-codex",
            "databricks-gpt-5-2",
            "databricks-gpt-5-1",
        ],
    )
    async def test_databricks_responses_api_models(self, model_name):
        """Databricks Responses models should use DatabricksResponsesLLM."""
        config = make_model_config(model_name, "databricks", max_output_tokens=128000)
        p_session, p_service = patch_session_and_config(config)

        mock_auth = MagicMock()
        mock_auth.token = "db-token"
        mock_auth.workspace_url = "https://example.com"
        mock_auth.auth_method = "PAT"

        mock_codex_cls = MagicMock()
        mock_codex_instance = MagicMock()
        mock_codex_cls.return_value = mock_codex_instance

        with (
            p_session,
            p_service,
            patch(
                "src.utils.databricks_auth.get_auth_context",
                new_callable=AsyncMock,
                return_value=mock_auth,
            ),
            patch(
                "src.utils.user_context.UserContext.get_user_token",
                return_value="user-tok",
            ),
            patch(
                "src.services.llm.manager.DatabricksURLUtils.construct_serving_endpoints_url",
                return_value="https://example.com/serving-endpoints",
            ),
            patch(
                "src.services.llm.handlers.databricks_responses_llm.DatabricksResponsesLLM",
                mock_codex_cls,
            ),
        ):
            await LLMManager.configure_kasal_llm(model_name, "group-1", None)
            mock_codex_cls.assert_called_once()
            call_kwargs = mock_codex_cls.call_args[1]
            assert call_kwargs["model"] == model_name
            assert call_kwargs["timeout"] == 300
            assert call_kwargs["max_tokens"] == 128000
            assert "temperature" not in call_kwargs

    @pytest.mark.asyncio
    async def test_databricks_no_auth_available_fails_closed(self):
        """When no Databricks credential resolves for the workspace, fail closed with
        a clear error instead of silently proceeding with no key (which surfaces as a
        confusing 'OPENAI_API_KEY is required' downstream)."""
        config = make_model_config("databricks-llama-4-maverick", "databricks")
        p_session, p_service = patch_session_and_config(config)

        with (
            p_session,
            p_service,
            patch(
                "src.utils.databricks_auth.get_auth_context",
                new_callable=AsyncMock,
                return_value=None,
            ),
            patch(
                "src.utils.user_context.UserContext.get_user_token", return_value=None
            ),
        ):
            with pytest.raises(
                ValueError,
                match="No Databricks credentials available for workspace 'group-1'",
            ):
                await LLMManager.configure_kasal_llm(
                    "databricks-llama-4-maverick", "group-1", None
                )

    @pytest.mark.asyncio
    async def test_databricks_import_error_raises(self):
        """ImportError for databricks_auth should re-raise."""
        config = make_model_config("databricks-llama-4-maverick", "databricks")
        p_session, p_service = patch_session_and_config(config)

        with (
            p_session,
            p_service,
            patch(
                "src.utils.databricks_auth.get_auth_context",
                side_effect=ImportError("no module"),
            ),
            patch(
                "src.utils.user_context.UserContext.get_user_token", return_value=None
            ),
        ):
            with pytest.raises(ImportError, match="databricks_auth module is required"):
                await LLMManager.configure_kasal_llm(
                    "databricks-llama-4-maverick", "group-1", None
                )

    @pytest.mark.asyncio
    async def test_gemini_provider(self):
        config = make_model_config("gemini-2.0-flash", "gemini")
        p_session, p_service = patch_session_and_config(config)
        with (
            p_session,
            p_service,
            patch(
                "src.services.llm.manager.ApiKeysService.get_provider_api_key",
                new_callable=AsyncMock,
                return_value="gem-key",
            ),
            patch("src.services.llm.llm_builders.LLM") as MockLLM,
            patch.dict(os.environ, {}, clear=False),
        ):
            await LLMManager.configure_kasal_llm("gemini-2.0-flash", "group-1", None)
            call_kwargs = MockLLM.call_args[1]
            assert call_kwargs["model"] == "gemini/gemini-2.0-flash"

    @pytest.mark.asyncio
    async def test_gemini_no_api_key_sets_env(self):
        config = make_model_config("gemini-2.0-flash", "gemini")
        p_session, p_service = patch_session_and_config(config)
        with (
            p_session,
            p_service,
            patch(
                "src.services.llm.manager.ApiKeysService.get_provider_api_key",
                new_callable=AsyncMock,
                return_value=None,
            ),
            patch("src.services.llm.llm_builders.LLM") as MockLLM,
            patch.dict(os.environ, {}, clear=False),
        ):
            await LLMManager.configure_kasal_llm("gemini-2.0-flash", "group-1", None)
            # Should still create LLM without api_key
            assert MockLLM.called

    @pytest.mark.asyncio
    async def test_fallback_provider(self):
        config = make_model_config("custom-model", "custom_provider")
        p_session, p_service = patch_session_and_config(config)
        with (
            p_session,
            p_service,
            patch("src.services.llm.llm_builders.LLM") as MockLLM,
        ):
            await LLMManager.configure_kasal_llm("custom-model", "group-1", None)
            call_kwargs = MockLLM.call_args[1]
            assert call_kwargs["model"] == "custom_provider/custom-model"

    @pytest.mark.asyncio
    async def test_non_gpt5_databricks_gets_temperature(self):
        config = make_model_config("databricks-llama-4-maverick", "databricks")
        p_session, p_service = patch_session_and_config(config)

        mock_auth = MagicMock()
        mock_auth.token = "db-token"
        mock_auth.workspace_url = "https://example.com"
        mock_auth.auth_method = "PAT"

        with (
            p_session,
            p_service,
            patch(
                "src.utils.databricks_auth.get_auth_context",
                new_callable=AsyncMock,
                return_value=mock_auth,
            ),
            patch(
                "src.utils.user_context.UserContext.get_user_token", return_value="tok"
            ),
            patch(
                "src.services.llm.manager.DatabricksURLUtils.construct_serving_endpoints_url",
                return_value="https://example.com/serving-endpoints",
            ),
            patch("src.services.llm.llm_builders.DatabricksRetryLLM") as MockRetryLLM,
        ):
            await LLMManager.configure_kasal_llm(
                "databricks-llama-4-maverick", "group-1", 0.5
            )
            call_kwargs = MockRetryLLM.call_args[1]
            assert call_kwargs["temperature"] == 0.5

    @pytest.mark.asyncio
    async def test_max_output_tokens_non_gpt5(self):
        config = make_model_config("gpt-4o", "openai", max_output_tokens=4096)
        p_session, p_service = patch_session_and_config(config)
        with (
            p_session,
            p_service,
            patch(
                "src.services.llm.manager.ApiKeysService.get_provider_api_key",
                new_callable=AsyncMock,
                return_value="key",
            ),
            patch("src.services.llm.llm_builders.LLM") as MockLLM,
        ):
            await LLMManager.configure_kasal_llm("gpt-4o", "group-1", None)
            call_kwargs = MockLLM.call_args[1]
            assert call_kwargs.get("max_tokens") == 4096
            assert "max_completion_tokens" not in call_kwargs


class TestGetLlm:
    """Test LLMManager.get_llm method."""

    @pytest.mark.asyncio
    async def test_get_llm_success(self):
        mock_ctx = MagicMock()
        mock_ctx.primary_group_id = "group-1"
        mock_llm = MagicMock()

        with (
            patch(
                "src.utils.user_context.UserContext.get_group_context",
                return_value=mock_ctx,
            ),
            patch.object(
                LLMManager,
                "configure_kasal_llm",
                new_callable=AsyncMock,
                return_value=mock_llm,
            ),
        ):
            result = await LLMManager.get_llm("test-model", temperature=0.5)
            assert result == mock_llm

    @pytest.mark.asyncio
    async def test_get_llm_raises_without_group_id(self):
        mock_ctx = MagicMock()
        mock_ctx.primary_group_id = None

        with patch(
            "src.utils.user_context.UserContext.get_group_context",
            return_value=mock_ctx,
        ):
            with pytest.raises(ValueError, match="group_id is REQUIRED"):
                await LLMManager.get_llm("test-model")

    @pytest.mark.asyncio
    async def test_get_llm_raises_when_no_context(self):
        with patch(
            "src.utils.user_context.UserContext.get_group_context", return_value=None
        ):
            with pytest.raises(ValueError, match="group_id is REQUIRED"):
                await LLMManager.get_llm("test-model")
