"""ConnectionService: validate_api_key and test_api_keys."""

import os
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.generation.connections import ConnectionService

from .support import AIOHTTP_SESSION_PATCH


class TestValidateApiKey:

    @pytest.mark.asyncio
    async def test_empty_key(self):
        svc = ConnectionService()
        valid, msg = await svc.validate_api_key("")
        assert valid is False
        assert "No API key" in msg

    @pytest.mark.asyncio
    async def test_none_key(self):
        svc = ConnectionService()
        valid, msg = await svc.validate_api_key(None)
        assert valid is False
        assert "No API key" in msg

    @pytest.mark.asyncio
    async def test_valid_key(self):
        svc = ConnectionService()

        mock_response = AsyncMock()
        mock_response.status = 200

        mock_session_ctx = AsyncMock()
        mock_session_ctx.__aenter__ = AsyncMock(return_value=mock_response)
        mock_session_ctx.__aexit__ = AsyncMock(return_value=False)

        mock_session = AsyncMock()
        mock_session.get = MagicMock(return_value=mock_session_ctx)

        mock_client_ctx = AsyncMock()
        mock_client_ctx.__aenter__ = AsyncMock(return_value=mock_session)
        mock_client_ctx.__aexit__ = AsyncMock(return_value=False)

        with patch(AIOHTTP_SESSION_PATCH, return_value=mock_client_ctx):
            valid, msg = await svc.validate_api_key("sk-test-key-12345")

        assert valid is True
        assert "valid" in msg.lower()

    @pytest.mark.asyncio
    async def test_invalid_key_status_401(self):
        svc = ConnectionService()

        mock_response = AsyncMock()
        mock_response.status = 401
        mock_response.text = AsyncMock(return_value="Unauthorized")

        mock_session_ctx = AsyncMock()
        mock_session_ctx.__aenter__ = AsyncMock(return_value=mock_response)
        mock_session_ctx.__aexit__ = AsyncMock(return_value=False)

        mock_session = AsyncMock()
        mock_session.get = MagicMock(return_value=mock_session_ctx)

        mock_client_ctx = AsyncMock()
        mock_client_ctx.__aenter__ = AsyncMock(return_value=mock_session)
        mock_client_ctx.__aexit__ = AsyncMock(return_value=False)

        with patch(AIOHTTP_SESSION_PATCH, return_value=mock_client_ctx):
            valid, msg = await svc.validate_api_key("sk-bad-key")

        assert valid is False
        assert "401" in msg

    @pytest.mark.asyncio
    async def test_network_error(self):
        svc = ConnectionService()

        mock_client_ctx = AsyncMock()
        mock_client_ctx.__aenter__ = AsyncMock(
            side_effect=ConnectionError("no network")
        )
        mock_client_ctx.__aexit__ = AsyncMock(return_value=False)

        with patch(AIOHTTP_SESSION_PATCH, return_value=mock_client_ctx):
            valid, msg = await svc.validate_api_key("sk-some-key")

        assert valid is False
        assert "error" in msg.lower()


class TestTestApiKeys:

    @pytest.mark.asyncio
    async def test_all_keys_present(self):
        svc = ConnectionService()
        svc.validate_api_key = AsyncMock(return_value=(True, "valid"))

        env = {
            "openai": "sk-1234567890",
            "anthropic": "ant-abc",
            "deepseek": "ds-xyz",
        }
        with patch(
            "src.services.settings.api_keys.ApiKeysService.get_provider_api_key",
            new_callable=AsyncMock,
            side_effect=lambda provider, group_id: env.get(provider),
        ) as lookup:
            results = await svc.test_api_keys(group_id="grp-1")
        # The CALLING workspace's keys, from ApiKeysService.
        assert {c.kwargs["group_id"] for c in lookup.await_args_list} == {"grp-1"}

        # Configured / not configured only: no part of any key is returned.
        assert results["openai"]["has_key"] is True
        assert results["openai"]["valid"] is True
        assert results["anthropic"] == {"has_key": True}
        assert results["deepseek"] == {"has_key": True}
        flat = repr({k: v for k, v in results.items() if k != "python_info"})
        for secret in env.values():
            assert secret[:4] not in flat

        # Python info
        assert "version" in results["python_info"]
        assert "executable" in results["python_info"]
        assert "platform" in results["python_info"]

    @pytest.mark.asyncio
    async def test_no_keys_present(self):
        svc = ConnectionService()

        # Remove all relevant keys
        env_clean = {
            k: v
            for k, v in os.environ.items()
            if k not in ("OPENAI_API_KEY", "ANTHROPIC_API_KEY", "DEEPSEEK_API_KEY")
        }
        with patch.dict(os.environ, env_clean, clear=True):
            results = await svc.test_api_keys()

        assert results["openai"]["has_key"] is False
        assert results["openai"]["valid"] is False
        assert results["anthropic"]["has_key"] is False
        assert results["deepseek"]["has_key"] is False

    @pytest.mark.asyncio
    async def test_openai_key_invalid(self):
        svc = ConnectionService()
        svc.validate_api_key = AsyncMock(return_value=(False, "invalid key"))

        with patch(
            "src.services.settings.api_keys.ApiKeysService.get_provider_api_key",
            new_callable=AsyncMock,
            side_effect=lambda provider, group_id: (
                "sk-bad" if provider == "openai" else None
            ),
        ):
            results = await svc.test_api_keys(group_id="grp-1")

        assert results["openai"]["has_key"] is True
        assert results["openai"]["valid"] is False
        # The provider's rejection text (which can echo a masked key) is dropped.
        assert results["openai"]["message"] == (
            "API key is configured but was not accepted"
        )

    @pytest.mark.asyncio
    async def test_a_key_in_the_environment_is_not_reported(self):
        """The env is shared by every workspace: it never counts as configured."""
        svc = ConnectionService()
        env = {"OPENAI_API_KEY": "sk-env", "ANTHROPIC_API_KEY": "ant-env"}
        with (
            patch.dict(os.environ, env, clear=False),
            patch(
                "src.services.settings.api_keys.ApiKeysService.get_provider_api_key",
                new_callable=AsyncMock,
                return_value=None,
            ),
        ):
            results = await svc.test_api_keys(group_id="grp-1")
        assert results["openai"]["has_key"] is False
        assert results["anthropic"]["has_key"] is False

    @pytest.mark.asyncio
    async def test_python_info_populated(self):
        svc = ConnectionService()

        env_clean = {
            k: v
            for k, v in os.environ.items()
            if k not in ("OPENAI_API_KEY", "ANTHROPIC_API_KEY", "DEEPSEEK_API_KEY")
        }
        with patch.dict(os.environ, env_clean, clear=True):
            results = await svc.test_api_keys()

        assert results["python_info"]["version"]
        assert results["python_info"]["executable"]
        assert results["python_info"]["platform"]
