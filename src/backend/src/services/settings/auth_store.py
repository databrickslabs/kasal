"""The service-backed implementation of the Databricks auth store.

``utils.auth_store`` defines the port; this class answers it from the services
that own the data: the workspace configuration (``DatabricksService``), the PAT
(``ApiKeysService``) and group memberships (``UserService`` / ``GroupService``).
It never opens a session. Each read is handed to ``db.auth_session.run_auth_read``,
which opens the auth-scoped session (see that module for why it is not
``routed_scoped_session``).

Every process that can reach the auth chain calls ``register_service_auth_store()``
once, before its first auth read. See ``services/CLAUDE.md``, "Authentication
store", for the list and the fail-closed rule.
"""

import logging
from typing import Optional

from sqlalchemy.ext.asyncio import AsyncSession

from src.db.auth_session import run_auth_read
from src.utils.auth_store import Membership, WorkspaceSettings, register_auth_store

logger = logging.getLogger(__name__)

#: Candidate key names, in the order a group's PAT is looked up.
PAT_KEY_NAMES = ("DATABRICKS_TOKEN", "DATABRICKS_API_KEY")


class ServiceAuthStore:
    """``AuthStore`` answered by the workspace, API-key, user and group services."""

    async def workspace_settings(self) -> Optional[WorkspaceSettings]:
        from src.services.databricks.workspace.service import DatabricksService

        async def read(session: AsyncSession) -> Optional[WorkspaceSettings]:
            config = await DatabricksService(session).get_databricks_config()
            if config is None:
                return None
            return WorkspaceSettings(
                workspace_url=config.workspace_url,
                ai_gateway_enabled=bool(getattr(config, "ai_gateway_enabled", False)),
            )

        return await run_auth_read(read)

    async def pat_for_group(self, group_id: str) -> Optional[str]:
        from src.services.settings.api_keys import ApiKeysService
        from src.utils.encryption_utils import EncryptionUtils

        async def read(session: AsyncSession) -> Optional[str]:
            api_service = ApiKeysService(session, group_id=group_id)
            for key_name in PAT_KEY_NAMES:
                try:
                    api_key = await api_service.find_by_name(key_name)
                    if api_key and api_key.encrypted_value:
                        pat = EncryptionUtils.decrypt_value(api_key.encrypted_value)
                        logger.info(
                            "[AUTH] Priority 2: PAT loaded from database (%s) with group_id=%s",
                            key_name,
                            group_id,
                        )
                        return pat
                # A failed key read is logged and reads as no PAT; the next
                # candidate is tried, as before.
                except Exception as e:  # noqa: BLE001 — logged, reads as no PAT
                    logger.warning("[AUTH PAT] Error loading %s: %s", key_name, e)
            return None

        return await run_auth_read(read)

    async def memberships(self, email: str) -> Membership:
        from src.db.loop_operations import execute_db_operation_smart
        from src.services.groups.groups import GroupService
        from src.services.groups.users import UserService

        async def _lookup(session: AsyncSession) -> Membership:
            logger.debug(
                "[USER CONTEXT] Creating UserService and calling get_or_create_user_by_email for %s",
                email,
            )
            user_service = UserService(session)
            # Don't update last_login to prevent locking
            user = await user_service.get_or_create_user_by_email(
                email, update_login=False
            )
            logger.debug(
                "[USER CONTEXT] get_or_create_user_by_email returned user: %s",
                user.email if user else "None",
            )

            if not user:
                logger.error("Failed to get or create user for email: %s", email)
                return None, []

            group_service = GroupService(session)
            # This returns list of tuples: (group, role)
            groups_with_roles = await group_service.get_user_groups_with_roles(user.id)

            # Single commit at the end for all changes
            await session.commit()
            logger.debug("[USER CONTEXT] Session committed for user %s", user.email)

            return user, groups_with_roles

        # Routed through the smart session, which reaches Lakebase when it is
        # active (where groups/users live) and local SQLite otherwise.
        return await execute_db_operation_smart(_lookup)


def register_service_auth_store() -> None:
    """Register ``ServiceAuthStore`` as this process's auth store (idempotent)."""
    register_auth_store(ServiceAuthStore())
