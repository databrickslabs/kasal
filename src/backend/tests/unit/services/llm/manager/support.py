"""Builders shared by the LLMManager suites."""

from unittest.mock import AsyncMock, MagicMock, patch


def make_model_config(
    name, provider, context_window=128000, max_output_tokens=4096, extra=None
):
    """Build a model config dict matching what ModelConfigService returns."""
    config = {
        "name": name,
        "provider": provider,
        "temperature": 0.7,
        "context_window": context_window,
        "max_output_tokens": max_output_tokens,
    }
    if extra:
        config.update(extra)
    return config


def patch_session_and_config(model_config_dict):
    """Create patches for routed_scoped_session and ModelConfigService.

    routed_scoped_session is imported inside configure_kasal_llm via
    ``from src.db.session import routed_scoped_session``, so we patch
    at the original module location.
    """
    mock_session = AsyncMock()
    mock_ctx = AsyncMock()
    mock_ctx.__aenter__.return_value = mock_session
    mock_ctx.__aexit__.return_value = None

    mock_service = AsyncMock()
    mock_service.get_model_config.return_value = model_config_dict

    return (
        patch("src.db.session.routed_scoped_session", return_value=mock_ctx),
        patch("src.services.llm.manager.ModelConfigService", return_value=mock_service),
    )


def make_aiohttp_session_mock(status, json_data=None, text_data="error"):
    """Build a nested async context manager mock for aiohttp.ClientSession."""
    mock_response = MagicMock()
    mock_response.status = status
    mock_response.json = AsyncMock(return_value=json_data or {})
    mock_response.text = AsyncMock(return_value=text_data)

    mock_post_ctx = MagicMock()
    mock_post_ctx.__aenter__ = AsyncMock(return_value=mock_response)
    mock_post_ctx.__aexit__ = AsyncMock(return_value=None)

    mock_session = MagicMock()
    mock_session.post.return_value = mock_post_ctx

    mock_session_ctx = MagicMock()
    mock_session_ctx.__aenter__ = AsyncMock(return_value=mock_session)
    mock_session_ctx.__aexit__ = AsyncMock(return_value=None)

    return mock_session_ctx, mock_session, mock_response
