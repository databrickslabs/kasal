"""Where the Jobs tool's workspace host and PAT come from, beyond its own config."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Optional

from src.services.tools.databricks_jobs_utils.log import logger


async def lookup_databricks_token(group_id: Optional[str]) -> Optional[str]:
    """The workspace's Databricks key from ApiKeysService, under any of its names.

    SECURITY: scoped to ``group_id``; None raises the same ValueError that
    ``get_provider_api_key`` raises for it (multi-tenant isolation).
    """
    from src.services.settings.api_keys import ApiKeysService

    if group_id is None:
        raise ValueError("SECURITY: group_id is required for API keys")
    for provider in ("databricks", "DATABRICKS_API_KEY", "DATABRICKS_TOKEN"):
        token = await ApiKeysService.get_provider_api_key(provider, group_id=group_id)
        if token:
            return token
    return None


def configured_host(
    tool_config: Mapping[str, object], initial_host: Optional[str]
) -> object:
    """The host the configuration names. An explicit ``databricks_host`` wins."""
    host: object = None
    if tool_config:
        if initial_host:
            host = initial_host
            logger.info("Using databricks_host from parameter: %s", host)
        # Check for the uppercase DATABRICKS_HOST (used in tool_factory.py),
        # then the lowercase spelling as a fallback
        elif "DATABRICKS_HOST" in tool_config:
            host = tool_config["DATABRICKS_HOST"]
            logger.info("Found DATABRICKS_HOST in config: %s", host)
        elif "databricks_host" in tool_config:
            host = tool_config["databricks_host"]
            logger.info("Found databricks_host in config: %s", host)

    if not host and initial_host:
        host = initial_host
        logger.info("Using databricks_host from parameter: %s", host)
    return host
