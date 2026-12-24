"""
Memory configuration service for managing active memory backend configurations.

This module handles the logic for determining which memory backend configuration
is active for a given context.
"""

from typing import Any, Optional

from src.core.logger import LoggerManager
from src.repositories.memory_backend_repository import MemoryBackendRepository
from src.schemas.memory_backend import (
    DatabricksMemoryConfig,
    LakebaseMemoryConfig,
    MemoryBackendConfig,
    MemoryBackendType,
)

logger = LoggerManager.get_instance().system


class MemoryConfigService:
    """Service for managing memory backend configuration retrieval."""

    def __init__(self, session: Any):
        """
        Initialize the service.

        Args:
            session: Database session from dependency injection
        """
        self.session = session
        self.repository = MemoryBackendRepository(session)

    async def get_active_config(
        self, group_id: Optional[str] = None
    ) -> Optional[MemoryBackendConfig]:
        """
        Get the active memory backend configuration.

        Priority order:
        1. If group_id provided: Get the latest updated active configuration for that group
        2. Otherwise: Get any default configuration marked with is_default=true

        Args:
            group_id: Group ID (optional - will try system default if not provided)

        Returns:
            Active memory backend configuration or None
        """
        repo = self.repository

        # If group_id is provided, get the latest active configuration for that group
        if group_id:
            # Get all active backends for the group, sorted by updated_at desc
            backends = await repo.get_by_group_id(group_id)

            # Filter for active backends and get the most recently updated one
            active_backends = [b for b in backends if b.is_active]
            if active_backends:
                # Prefer Databricks or Lakebase backend if available
                databricks_backends = [
                    b
                    for b in active_backends
                    if b.backend_type == MemoryBackendType.DATABRICKS
                ]
                lakebase_backends = [
                    b
                    for b in active_backends
                    if b.backend_type == MemoryBackendType.LAKEBASE
                ]
                if databricks_backends:
                    latest_backend = sorted(
                        databricks_backends, key=lambda x: x.updated_at, reverse=True
                    )[0]
                    logger.info(f"Preferring Databricks backend: {latest_backend.name}")
                elif lakebase_backends:
                    latest_backend = sorted(
                        lakebase_backends, key=lambda x: x.updated_at, reverse=True
                    )[0]
                    logger.info(f"Preferring Lakebase backend: {latest_backend.name}")
                else:
                    latest_backend = sorted(
                        active_backends, key=lambda x: x.updated_at, reverse=True
                    )[0]

                # Convert databricks_config dict to DatabricksMemoryConfig if needed
                databricks_config = None
                if (
                    latest_backend.databricks_config
                    and latest_backend.backend_type == MemoryBackendType.DATABRICKS
                ):
                    config_dict = latest_backend.databricks_config.copy()

                    # Get workspace_url from unified auth if not set
                    if not config_dict.get("workspace_url"):
                        try:
                            from src.utils.databricks_auth import get_auth_context

                            auth = await get_auth_context()
                            if auth and auth.workspace_url:
                                config_dict["workspace_url"] = auth.workspace_url
                                logger.info(
                                    f"Auto-populating workspace_url from unified {auth.auth_method} auth: {auth.workspace_url}"
                                )
                        except Exception as e:
                            logger.warning(
                                f"Failed to get workspace URL from unified auth: {e}"
                            )

                    databricks_config = DatabricksMemoryConfig(**config_dict)

                # Convert lakebase_config dict to LakebaseMemoryConfig if needed
                lakebase_config = None
                if (
                    latest_backend.lakebase_config
                    and latest_backend.backend_type == MemoryBackendType.LAKEBASE
                ):
                    lakebase_config = LakebaseMemoryConfig(
                        **latest_backend.lakebase_config
                    )

                logger.info(
                    f"Found latest active backend for group {group_id}: {latest_backend.name} (type: {latest_backend.backend_type})"
                )

                cognitive_config = None
                if latest_backend.cognitive_config:
                    from src.schemas.memory_backend import MemoryTuningConfig

                    cognitive_config = MemoryTuningConfig(
                        **latest_backend.cognitive_config
                    )

                config = MemoryBackendConfig(
                    backend_type=latest_backend.backend_type,
                    databricks_config=databricks_config,
                    lakebase_config=lakebase_config,
                    cognitive_config=cognitive_config,
                    custom_config=latest_backend.custom_config,
                )

                logger.info(
                    "Created MemoryBackendConfig (cognitive_config=%s)",
                    "set" if cognitive_config is not None else "default",
                )
                return config

        from src.utils.databricks_app import LakebaseAppResource

        installed = LakebaseAppResource.from_env()
        if installed and group_id:
            if backends:
                # A team that explicitly deactivated its configurations keeps
                # memory off; installation defaults apply to unconfigured teams.
                return None
            return MemoryBackendConfig(
                backend_type=MemoryBackendType.LAKEBASE,
                lakebase_config=LakebaseMemoryConfig(
                    instance_name=installed.endpoint or installed.host,
                    tables_initialized=True,
                ),
            )

        # If no group-specific backend was found:
        # Only fall back to a system-wide default when NO group_id is provided.
        # When a group_id is provided but the workspace has not configured memory,
        # we must return None so the engine uses the built-in default (Chroma/SQLite)
        # rather than inheriting a system default Databricks backend.
        if not group_id:
            all_backends = await repo.get_all()
            for backend in all_backends:
                if backend.is_active and backend.is_default:
                    # Convert databricks_config dict to DatabricksMemoryConfig if needed
                    databricks_config = None
                    if (
                        backend.databricks_config
                        and backend.backend_type == MemoryBackendType.DATABRICKS
                    ):
                        config_dict = backend.databricks_config.copy()

                        # Get workspace_url from unified auth if not set
                        if not config_dict.get("workspace_url"):
                            try:
                                from src.utils.databricks_auth import get_auth_context

                                auth = await get_auth_context()
                                if auth and auth.workspace_url:
                                    config_dict["workspace_url"] = auth.workspace_url
                                    logger.info(
                                        f"Auto-populating workspace_url from unified {auth.auth_method} auth: {auth.workspace_url}"
                                    )
                            except Exception as e:
                                logger.warning(
                                    f"Failed to get workspace URL from unified auth: {e}"
                                )

                        databricks_config = DatabricksMemoryConfig(**config_dict)

                    # Convert lakebase_config dict to LakebaseMemoryConfig if needed
                    lakebase_config = None
                    if (
                        backend.lakebase_config
                        and backend.backend_type == MemoryBackendType.LAKEBASE
                    ):
                        lakebase_config = LakebaseMemoryConfig(
                            **backend.lakebase_config
                        )

                    cognitive_config = None
                    if backend.cognitive_config:
                        from src.schemas.memory_backend import MemoryTuningConfig

                        cognitive_config = MemoryTuningConfig(
                            **backend.cognitive_config
                        )

                    return MemoryBackendConfig(
                        backend_type=backend.backend_type,
                        databricks_config=databricks_config,
                        lakebase_config=lakebase_config,
                        cognitive_config=cognitive_config,
                        custom_config=backend.custom_config,
                    )

        return None
