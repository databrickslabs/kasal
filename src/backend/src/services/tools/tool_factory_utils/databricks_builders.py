"""The Databricks tools that need more than their configuration to be built.

Each builder resolves the credential its tool runs with (OBO token, the run's
group, a PAT) and the workspace host, through ``CredentialSource``: the
factory's credential plumbing, passed in so a patch on the factory applies here
too. What is logged is masked (``mask_sensitive_fields``), never a secret.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Mapping
from typing import Callable, Dict, Optional, Protocol

from src.services.tools.base import BaseTool
from src.services.tools.tool_factory_utils.config_aliases import pick_alias
from src.utils.auth_context import AuthContext
from src.utils.sensitive_data_utils import mask_sensitive_fields

logger = logging.getLogger(__name__)

# A registered tool class, as the factory calls it.
ToolCtor = Callable[..., BaseTool]


class CredentialSource(Protocol):
    """What the builders read from ``ToolFactory``."""

    @property
    def config(self) -> object: ...

    @property
    def api_keys_service(self) -> object: ...

    def _auth_context(self) -> Optional[AuthContext]: ...

    def _service_pat(self) -> Optional[str]: ...

    def _get_api_key(self, key_name: str) -> Optional[str]: ...

    def _user_token_for(
        self,
        tool_config: Mapping[str, object],
        tool_name: str,
        *,
        group_fallback: bool = True,
    ) -> Optional[str]: ...

    def _group_id_for(self, tool_name: str) -> Optional[str]: ...

    def _workspace_url_from_service(self, group_id: Optional[str]) -> Optional[str]: ...


def _jobs_pat(source: CredentialSource, jobs_config: Mapping[str, object]) -> object:
    """The PAT the Jobs tool runs with: its config's, the unified auth token,
    else the workspace's stored key."""
    api_key = jobs_config.get("DATABRICKS_API_KEY", "")
    auth = source._auth_context()
    databricks_api_key = auth.token if auth else None
    if not databricks_api_key and not api_key:
        if source.api_keys_service is not None:
            logger.info(
                "Using ApiKeysService to get DATABRICKS_API_KEY for DatabricksJobsTool"
            )
            databricks_api_key = source._service_pat()
            if databricks_api_key:
                logger.info(
                    "Retrieved DATABRICKS_API_KEY for DatabricksJobsTool from ApiKeysService"
                )
        else:
            logger.warning(
                "No ApiKeysService available - DatabricksJobsTool PAT lookup may fail"
            )
    return api_key or databricks_api_key


def build_jobs_tool(
    source: CredentialSource,
    tool_class: ToolCtor,
    tool_config: Dict[str, object],
    result_as_answer: bool,
) -> BaseTool:
    """DatabricksJobsTool. The Jobs API does NOT support OBO scopes: even with
    a user token, its calls need a PAT."""
    jobs_config = {**tool_config}
    user_token = source._user_token_for(
        tool_config, "DatabricksJobsTool", group_fallback=False
    )
    group_id = source._group_id_for("DatabricksJobsTool")

    final_api_key = _jobs_pat(source, jobs_config)
    if final_api_key:
        jobs_config["DATABRICKS_API_KEY"] = final_api_key
        logger.info("Injected DATABRICKS_API_KEY into DatabricksJobsTool config")

    databricks_host = tool_config.get("DATABRICKS_HOST")
    if not databricks_host:
        auth = source._auth_context()
        databricks_host = auth.workspace_url if auth else None
        if not databricks_host:
            databricks_host = source._workspace_url_from_service(group_id)
            if databricks_host:
                jobs_config["DATABRICKS_HOST"] = databricks_host

    logger.info(
        "Creating DatabricksJobsTool with tool_config: %s",
        mask_sensitive_fields(jobs_config),
    )
    return tool_class(
        databricks_host=databricks_host,
        tool_config=jobs_config,
        user_token=user_token,
        group_id=group_id,
        result_as_answer=result_as_answer,
    )


def _genie_pat(source: CredentialSource, tool_config: Mapping[str, object]) -> object:
    """The PAT GenieTool runs with when there is no OBO token: its config's
    ``api_key``, the unified auth token, else the workspace's stored key."""
    api_key = tool_config.get("api_key", "")
    auth = source._auth_context()
    databricks_api_key = auth.token if auth else None
    if databricks_api_key or api_key:
        return api_key or databricks_api_key
    if source.api_keys_service is not None:
        logger.info("Using ApiKeysService to get DATABRICKS_API_KEY")
        return source._service_pat()
    logger.warning("DATABRICKS_API_KEY not found via service")
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return source._get_api_key("DATABRICKS_API_KEY")
    return source._service_pat()


def _genie_host(
    source: CredentialSource,
    tool_config: Mapping[str, object],
    genie_tool_config: Dict[str, object],
) -> None:
    """Set GenieTool's DATABRICKS_HOST: its config's, else unified auth's; left
    unset, the tool auto-detects it inside Databricks Apps."""
    if "DATABRICKS_HOST" in tool_config:
        genie_tool_config["DATABRICKS_HOST"] = tool_config["DATABRICKS_HOST"]
        logger.info(
            "Using DATABRICKS_HOST from config: %s", tool_config["DATABRICKS_HOST"]
        )
        return
    auth = source._auth_context()
    databricks_host = auth.workspace_url if auth else None
    if databricks_host:
        genie_tool_config["DATABRICKS_HOST"] = databricks_host
        logger.info("Using DATABRICKS_HOST from unified auth: %s", databricks_host)
    else:
        logger.info(
            "DATABRICKS_HOST not in config or environment - GenieTool will auto-detect if in Databricks Apps"
        )


def build_genie_tool(
    source: CredentialSource,
    tool_class: ToolCtor,
    tool_config: Dict[str, object],
    tool_config_override: Optional[Dict[str, object]],
    result_as_answer: bool,
) -> BaseTool:
    """GenieTool: OBO when there is a user token, else a PAT; and its space."""
    logger.info("GenieTool raw tool_config: %s", mask_sensitive_fields(tool_config))
    logger.info(
        "GenieTool tool_config_override: %s",
        mask_sensitive_fields(tool_config_override or {}),
    )
    genie_tool_config = {**tool_config}
    group_id = source._group_id_for("GenieTool")
    user_token = source._user_token_for(tool_config, "GenieTool")

    # Without a user token (OAuth in Databricks Apps), a PAT
    if not user_token:
        final_api_key = _genie_pat(source, tool_config)
        if final_api_key:
            genie_tool_config["DATABRICKS_API_KEY"] = final_api_key

    _genie_host(source, tool_config, genie_tool_config)

    found, space_id = pick_alias(
        tool_config_override, tool_config, ("spaceId", "space_id")
    )
    if found:
        genie_tool_config["spaceId"] = space_id

    logger.info(
        "Creating GenieTool with config, OBO: %s, group_id: %s",
        bool(user_token),
        group_id,
    )
    logger.info(
        "GenieTool config being passed: %s",
        mask_sensitive_fields(genie_tool_config),
    )
    return tool_class(
        tool_config=genie_tool_config,
        tool_id=tool_config.get("tool_id", None),
        token_required=False,
        user_token=user_token,
        group_id=group_id,  # CRITICAL: Pass group_id for PAT authentication
        result_as_answer=result_as_answer,
    )


def build_agentbricks_tool(
    source: CredentialSource,
    tool_class: ToolCtor,
    tool_config: Dict[str, object],
    tool_config_override: Optional[Dict[str, object]],
    result_as_answer: bool,
) -> BaseTool:
    """AgentBricksTool: OBO with a group fallback, and its serving endpoint."""
    logger.info(
        "AgentBricksTool raw tool_config: %s", mask_sensitive_fields(tool_config)
    )
    logger.info(
        "AgentBricksTool tool_config_override: %s",
        mask_sensitive_fields(tool_config_override or {}),
    )
    agentbricks_tool_config = {**tool_config}
    group_id = source._group_id_for("AgentBricksTool")
    user_token = source._user_token_for(tool_config, "AgentBricksTool")

    found, endpoint_name = pick_alias(
        tool_config_override, tool_config, ("endpointName", "endpoint_name")
    )
    if found:
        agentbricks_tool_config["endpointName"] = endpoint_name

    logger.info(
        "Creating AgentBricksTool with config, OBO: %s, group_id: %s",
        bool(user_token),
        group_id,
    )
    logger.info(
        "AgentBricksTool config being passed: %s",
        mask_sensitive_fields(agentbricks_tool_config),
    )
    return tool_class(
        tool_config=agentbricks_tool_config,
        tool_id=tool_config.get("tool_id", None),
        token_required=False,
        user_token=user_token,
        group_id=group_id,  # CRITICAL: Pass group_id for PAT authentication
        result_as_answer=result_as_answer,
    )


def build_gmail_tool(
    source: CredentialSource,
    tool_class: ToolCtor,
    tool_config: Dict[str, object],
    tool_config_override: Optional[Dict[str, object]],
    result_as_answer: bool,
) -> BaseTool:
    """Gmail via the UC connections proxy. STRICTLY OBO: the proxy resolves the
    Google account from the calling identity, and Kasal's PAT/SPN credentials
    are group-SHARED, so a fallback would map every caller in a group to one
    mailbox. The tool refuses to run without the per-user OBO token."""
    from src.utils.user_context import UserContext

    gmail_context = UserContext.get_group_context()
    personal_group_id = getattr(
        getattr(gmail_context, "current_user", None), "personal_group_id", None
    )
    factory_config = source.config if isinstance(source.config, Mapping) else {}
    return tool_class(
        tool_config={**tool_config, **(tool_config_override or {})},
        personal_group_id=personal_group_id,
        tool_id=tool_config.get("tool_id", None),
        user_token=source._user_token_for(tool_config, "Gmail"),
        group_id=factory_config.get("group_id"),
        user_email=factory_config.get("user_email"),
        result_as_answer=result_as_answer,
    )
