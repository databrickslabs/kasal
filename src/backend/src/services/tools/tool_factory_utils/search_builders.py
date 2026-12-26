"""The keyword arguments the Perplexity and Serper search tools are built with.

The API key is the calling workspace's (the factory reads it from the API Keys
service), never the process environment, which every workspace shares.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from typing import Dict

from src.utils.sensitive_data_utils import mask_sensitive_fields

logger = logging.getLogger(__name__)

# Frontend fields SerperDevTool does not accept.
_SERPER_UI_FIELDS = ("endpoint_type", "search_url", "serper_api_key")
_SERPER_SEARCH_TYPES = ("search", "news")


def perplexity_kwargs(
    tool_config: Mapping[str, object],
    api_key: object,
    result_as_answer: bool,
) -> Dict[str, object]:
    """PerplexitySearchTool takes the key as ``api_key``, not ``perplexity_api_key``."""
    tool_kwargs: Dict[str, object] = {**tool_config}
    if api_key:
        tool_kwargs["api_key"] = api_key
        tool_kwargs.pop("perplexity_api_key", None)
    tool_kwargs["result_as_answer"] = result_as_answer
    logger.info(
        "Creating PerplexityTool with config: %s", mask_sensitive_fields(tool_kwargs)
    )
    return tool_kwargs


def map_serper_endpoint(tool_config: Dict[str, object]) -> None:
    """The UI's ``endpoint_type`` is SerperDevTool's ``search_type`` (search or
    news; anything else is a plain search). An explicit ``search_type`` wins."""
    logger.info(
        "SerperDevTool - incoming tool_config: %s", mask_sensitive_fields(tool_config)
    )
    if "endpoint_type" not in tool_config or "search_type" in tool_config:
        return
    endpoint_type = tool_config["endpoint_type"]
    if endpoint_type in _SERPER_SEARCH_TYPES:
        tool_config["search_type"] = endpoint_type
        logger.info(
            "SerperDevTool - Mapped endpoint_type '%s' to search_type", endpoint_type
        )
    else:
        logger.warning(
            "SerperDevTool - Unsupported endpoint_type '%s', defaulting to 'search'",
            endpoint_type,
        )
        tool_config["search_type"] = "search"


def serper_kwargs(
    tool_config: Mapping[str, object],
    api_key: object,
    result_as_answer: bool,
) -> Dict[str, object]:
    """The config without the UI's fields, with the key as ``api_key``."""
    tool_kwargs: Dict[str, object] = {**tool_config}
    if api_key:
        tool_kwargs["api_key"] = api_key
    for field in _SERPER_UI_FIELDS:
        tool_kwargs.pop(field, None)
    tool_kwargs["result_as_answer"] = result_as_answer
    logger.info(
        "SerperDevTool - final tool_config_with_key: %s",
        mask_sensitive_fields(tool_kwargs),
    )
    logger.info(
        "SerperDevTool - search_type in config: %s",
        tool_kwargs.get("search_type", "NOT SET"),
    )
    return tool_kwargs
