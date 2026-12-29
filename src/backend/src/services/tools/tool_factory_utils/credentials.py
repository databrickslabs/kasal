"""The credential plumbing ``ToolFactory`` builds the Databricks tools with.

Tools are built from sync code that may be inside a running loop. These bridges
keep the behaviour the builders have always had: with a loop running, the
coroutine runs on a worker thread, which starts with an EMPTY context (no
UserContext token or group); without one, it runs here.

A mixin rather than free functions: tests (and the builders) reach these as
``factory._auth_context()`` and friends, so a patch on the factory applies to
every path that resolves a credential.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import logging
from collections.abc import Mapping
from typing import Awaitable, Callable, Optional, ParamSpec, TypeVar

from src.utils.auth_context import AuthContext

logger = logging.getLogger(__name__)

_T = TypeVar("_T")
_P = ParamSpec("_P")


class ToolCredentialsMixin:
    """OBO token, group, unified auth and the workspace host, for one factory."""

    config: object
    user_token: Optional[str]

    def _run_in_new_loop(
        self,
        async_func: Callable[_P, Awaitable[_T]],
        *args: _P.args,
        **kwargs: _P.kwargs,
    ) -> _T:
        """Run an async function in a new event loop in a separate thread"""
        loop = asyncio.new_event_loop()
        try:
            asyncio.set_event_loop(loop)
            return loop.run_until_complete(async_func(*args, **kwargs))
        finally:
            loop.close()

    def _call_in_new_loop(
        self, async_func: Callable[..., Awaitable[_T]], *args: object
    ) -> _T:
        """``async_func(*args)`` on a private event loop, from this sync code."""
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return self._run_in_new_loop(async_func, *args)
        with concurrent.futures.ThreadPoolExecutor() as pool:
            return pool.submit(self._run_in_new_loop, async_func, *args).result()

    def _auth_context(self) -> Optional[AuthContext]:
        """``get_auth_context()`` from this sync code: None when no credential is
        configured. It catches its own failures; only AuthStoreNotRegistered
        (a process that never registered the store) propagates, by design."""
        from src.utils.databricks_auth import get_auth_context

        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return asyncio.run(get_auth_context())
        with concurrent.futures.ThreadPoolExecutor() as pool:
            return pool.submit(self._run_in_new_loop, get_auth_context).result()

    def _config_group_id(self) -> Optional[str]:
        """The run's group from the factory config, when it names one."""
        if not isinstance(self.config, Mapping):
            return None
        group_id = self.config.get("group_id")
        return group_id if isinstance(group_id, str) and group_id else None

    def _group_ids_for_tools(self) -> list[str]:
        """Which workspaces' configuration this factory may read.

        Prefers the live request context over the config dict: the config is a
        snapshot taken when a run was queued, and a tool built later must not
        reach into a workspace on the strength of a stale value.
        """
        from src.utils.user_context import UserContext

        group_context = UserContext.get_group_context()
        if group_context and group_context.group_ids:
            return list(group_context.group_ids)
        group_id = self._config_group_id()
        return [group_id] if group_id else []

    def _workspace_url_from_service(self, group_id: Optional[str]) -> Optional[str]:
        """The workspace URL in THIS group's Databricks configuration, as
        ``https://...``. Without a group there is none to read: the provider would
        read the row with no group, which is another tenant's configuration."""
        if not group_id:
            logger.warning(
                "No group_id - DATABRICKS_HOST not read from a Databricks configuration"
            )
            return None
        from src.services.databricks.workspace.config_provider import (
            DatabricksConfigProvider,
        )

        async def get_workspace_url() -> Optional[str]:
            url = await DatabricksConfigProvider.workspace_url(group_id=group_id)
            if not url:
                return None
            workspace_url = str(url).rstrip("/")
            if not workspace_url.startswith("https://"):
                workspace_url = f"https://{workspace_url}"
            return workspace_url

        databricks_host = self._call_in_new_loop(get_workspace_url)
        if databricks_host:
            logger.info(
                "Retrieved DATABRICKS_HOST from DatabricksService: %s", databricks_host
            )
        else:
            logger.warning("Could not retrieve DATABRICKS_HOST from DatabricksService")
        return databricks_host

    def _user_token_for(
        self,
        tool_config: Mapping[str, object],
        tool_name: str,
        *,
        group_fallback: bool = True,
    ) -> Optional[str]:
        """The OBO token a tool runs with: its config's, the factory's, then the
        request context's and (``group_fallback``) the group context's."""
        configured = tool_config.get("user_token")
        if isinstance(configured, str) and configured:
            return configured
        if self.user_token:
            return self.user_token
        from src.utils.user_context import UserContext

        user_token = UserContext.get_user_token()
        if user_token:
            logger.info("Extracted user token for %s", tool_name)
            return user_token
        logger.warning("No user token found in context for %s", tool_name)
        if not group_fallback:
            return None
        group_context = UserContext.get_group_context()
        if group_context and group_context.access_token:
            logger.info("Found user token in group context")
            return group_context.access_token
        logger.warning("No user token in group context either")
        return None

    def _group_id_for(self, tool_name: str) -> Optional[str]:
        """The run's group from the factory config. A tool running in a CrewAI
        thread has no UserContext, so PAT authentication needs it passed."""
        group_id = self._config_group_id()
        if group_id:
            logger.info(
                "Extracted group_id from factory config for %s: %s", tool_name, group_id
            )
        elif isinstance(self.config, Mapping):
            logger.warning(
                "No group_id in factory config - PAT authentication may fail for %s",
                tool_name,
            )
        return group_id

    async def _validate_databricks_auth(self) -> tuple[bool, str]:
        """Whether a Databricks credential is configured: ``(is_valid, why)``.

        Neither ``get_auth_context`` nor ``DatabricksConfigProvider.get`` raises
        for a missing or unreadable credential (both answer None); the one error
        that reaches here is AuthStoreNotRegistered, which must fail closed.
        """
        from src.services.databricks.workspace.config_provider import (
            DatabricksConfigProvider,
        )
        from src.utils.databricks_auth import get_auth_context

        if self.user_token:
            logger.info("[AUTH VALIDATION] User token available for OBO authentication")
            return (True, "OBO authentication available")

        auth = await get_auth_context()
        if auth and (auth.token or auth.workspace_url):
            logger.info("[AUTH VALIDATION] Unified auth context available")
            return (True, "Unified authentication available")

        group_id = self._config_group_id() or "default"
        # Via the provider, which takes group_id as a real argument. A hand-rolled
        # get_databricks_config(group_id=...) once raised TypeError here (the
        # method takes no arguments) and reported "no config" for every workspace.
        config = await DatabricksConfigProvider.get(group_id=group_id)
        if not (config and config.workspace_url):
            logger.warning(
                "[AUTH VALIDATION] No Databricks config found for group %s", group_id
            )
            return (False, f"No Databricks configuration for group {group_id}")
        if config.api_key or config.client_id or config.oauth_enabled:
            logger.info(
                "[AUTH VALIDATION] Databricks config found for group %s", group_id
            )
            return (True, "Database configuration available")
        logger.warning(
            "[AUTH VALIDATION] Databricks config exists but no auth method configured"
        )
        return (False, "No authentication method configured in database")
