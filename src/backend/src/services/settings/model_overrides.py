"""A workspace's view of the model catalog: the global rows with its own overrides.

The catalog is two-tier. A global row (``group_id`` NULL) defines how to call a
model; a workspace may hold its own override of a key, and an override changes
``enabled`` only. ``GroupModelOverridesMixin`` gives ``ModelConfigService`` the
read side (one model per key as a workspace sees it) and the toggles (a
workspace's override, or the global row for a system admin).
"""

from typing import Dict, List, Optional

from src.core.cache import model_config_cache
from src.core.exceptions import ForbiddenError, KasalError
from src.core.logger import LoggerManager
from src.models.model_config import ModelConfig
from src.repositories.model_config_repository import ModelConfigRepository
from src.utils.user_context import GroupContext

logger = LoggerManager.get_instance().crew

#: Columns a group's override row copies from the catalog row it overrides.
_OVERRIDE_COPY_FIELDS = (
    "key",
    "name",
    "provider",
    "temperature",
    "context_window",
    "max_output_tokens",
    "extended_thinking",
    "thinking_budget_tokens",
    "reasoning_effort",
    "params",
    "unsupported_params",
)


class GroupModelOverridesMixin:
    """The catalog as one workspace sees it, and the toggles that change that view."""

    repository: ModelConfigRepository

    @staticmethod
    def _overlay(definition: ModelConfig, override: ModelConfig) -> ModelConfig:
        """The catalog row as one group sees it: its definition, the group's
        ``enabled`` (and the override's id and group, which identify it).

        A new, transient object that is never added to a session, so reading
        it can never write to either row.
        """
        columns = ModelConfig.__table__.columns.keys()
        view = ModelConfig(**{c: getattr(definition, c, None) for c in columns})
        view.id = override.id
        view.group_id = override.group_id
        view.enabled = override.enabled
        return view

    @classmethod
    def _effective(
        cls, rows: List[ModelConfig], group_id: Optional[str]
    ) -> List[ModelConfig]:
        """One model per key as ``group_id`` sees it.

        The global row, with the group's own override (its ``enabled``) laid
        over it; a key only the group has is its own row. Rows of any other
        group are ignored, so ``rows`` may hold more than the group's scope.
        """
        by_key: Dict[str, ModelConfig] = {m.key: m for m in rows if m.group_id is None}
        if group_id:
            for m in rows:
                if m.group_id == group_id:
                    base = by_key.get(m.key)
                    by_key[m.key] = cls._overlay(base, m) if base is not None else m
        return list(by_key.values())

    async def find_all_for_group(
        self, group_context: GroupContext
    ) -> List[ModelConfig]:
        """
        Get all model configurations for a specific group.

        PERFORMANCE: Uses TTL cache (5 min) to reduce database queries.
        Cache is automatically invalidated when model configs are mutated.

        Shows:
        1. Default models (group_id = null) - visible to everyone
        2. The CURRENT workspace's models (``primary_group_id``: the selected
           workspace, or where a no-selection request creates its data)
        3. If a model has both default and group versions, the group version takes precedence

        The query is scoped to exactly the group the cache is keyed by. It used
        to merge every id in ``group_ids`` under the primary id's key, so a
        no-selection (union) request cached workspace B's models and disables
        as workspace A's list, and Auto picked from it (audit V5-2).

        Args:
            group_context: Group context with group IDs

        Returns:
            List of model configurations for the group
        """
        # The cache key IS the query scope: one workspace, or the defaults.
        scope_group_id = group_context.primary_group_id if group_context else None
        cache_group_id = scope_group_id or "__default__"

        # =========================================================================
        # TTL CACHE: Check cache first
        # =========================================================================
        cached_models: Optional[List[ModelConfig]] = await model_config_cache.get(
            cache_group_id, "models"
        )
        if cached_models is not None:
            logger.info(
                "[CACHE HIT] Returning %d cached models for group %s",
                len(cached_models),
                cache_group_id,
            )
            return cached_models

        # Cache miss - fetch from database
        logger.info(
            "[CACHE MISS] Fetching models from database for group %s", cache_group_id
        )
        all_models = await self.repository.find_all()

        # Without a group, the default models only; else with its overrides.
        result = self._effective(all_models, scope_group_id)

        # =========================================================================
        # CACHE: Store result for future requests
        # =========================================================================
        await model_config_cache.set(cache_group_id, "models", result)
        logger.info(
            "[CACHE SET] Cached %d models for group %s", len(result), cache_group_id
        )

        return result

    async def find_enabled_models_for_group(
        self, group_context: GroupContext
    ) -> List[ModelConfig]:
        """
        Get all enabled model configurations for a specific group.

        Applies group overrides first, then filters by enabled. This ensures that
        a workspace-level disable will properly hide a model even if the global
        default is enabled.

        Args:
            group_context: Group context with group IDs

        Returns:
            List of enabled model configurations effective for the group
        """
        # First compute the effective models for the group (with overrides applied)
        effective_models = await self.find_all_for_group(group_context)

        # Then filter to only enabled ones
        return [m for m in effective_models if getattr(m, "enabled", True)]

    async def find_all_global(self) -> List[ModelConfig]:
        """Return all global (system-wide) model configurations (group_id is None)."""
        return await self.repository.find_all_global()

    async def toggle_global_enabled(
        self, key: str, enabled: bool
    ) -> Optional[ModelConfig]:
        """Toggle enabled on the global model by key (does not create group override)."""
        updated = await self.repository.toggle_global_enabled(key, enabled)
        if not updated:
            return None

        # Invalidate entire cache since global models affect all groups
        await model_config_cache.clear()
        logger.info("[CACHE INVALIDATE] Model config cache cleared after toggle_global")

        return await self.repository.find_global_by_key(key)

    async def _toggle_target(
        self, key: str, primary_group_id: Optional[str]
    ) -> Optional[ModelConfig]:
        """The row a toggle of ``key`` changes: this group's override, else the global
        row. Only the CURRENT group counts, never another id in ``group_ids``."""
        target_model = None
        default_model = None
        for model in await self.repository.find_all():
            if model.key != key:
                continue
            if model.group_id is None:
                default_model = default_model or model
            elif primary_group_id and model.group_id == primary_group_id:
                target_model = target_model or model
        return target_model or default_model

    async def toggle_model_enabled_with_group(
        self, key: str, enabled: bool, group_context: GroupContext
    ) -> Optional[ModelConfig]:
        """
        Toggle a model for the current group (``primary_group_id``) only.

        The first toggle stores the group's override: a complete copy of the
        catalog row with the requested ``enabled``. Later toggles flip that
        row. Only this group resolves it (see ``ModelConfigRepository.
        find_by_key``), and at run time it contributes only ``enabled``.

        Args:
            key: Key of the model to toggle
            enabled: New enabled status
            group_context: Group context with group IDs

        Returns:
            Updated model configuration, or None if not found

        Raises:
            HTTPException: If not authorized or toggle fails
        """
        try:
            # The row this group toggles: its own override of ``key``, else the
            # global row. The group is the CURRENT one (``primary_group_id``),
            # never any other id in ``group_ids``.
            primary_group_id = group_context.primary_group_id if group_context else None
            target_model = await self._toggle_target(key, primary_group_id)

            if not target_model:
                logger.warning("Model with key %s not found", key)
                return None

            # Must have a valid group context to toggle models
            if primary_group_id is None or group_context is None:
                logger.warning("No group context provided for toggling model %s", key)
                raise ForbiddenError(detail="Group context required to toggle models")

            if target_model.group_id is None:
                existing_group_model = await self.repository.find_by_key_and_group(
                    key, primary_group_id
                )
                if not existing_group_model:
                    # The group's override: a COMPLETE copy of the catalog row
                    # (a partial one dropped the endpoint, refusals and thinking
                    # settings), resolved by this group only.
                    model_data = {
                        field: getattr(target_model, field, None)
                        for field in _OVERRIDE_COPY_FIELDS
                    }
                    model_data.update(
                        enabled=enabled,
                        group_id=primary_group_id,
                        created_by_email=group_context.group_email,
                    )
                    result = await self.repository.create(model_data)
                    await _invalidate_model_cache(primary_group_id, key)
                    return result

            # Toggle the group's own override in its group scope
            await self.repository.toggle_enabled_in_group(
                key, primary_group_id, enabled
            )
            await _invalidate_model_cache(primary_group_id, key)
            return await self.repository.find_by_key_and_group(key, primary_group_id)

        except KasalError:
            raise
        except Exception as e:
            # Not logged here: the KasalError handler logs this detail at ERROR.
            raise KasalError(detail=f"Failed to toggle model: {str(e)}") from e


async def _invalidate_model_cache(group_id: str, key: str) -> None:
    """Drop the cached model list and ``key``'s row for ``group_id``, and the default list."""
    await model_config_cache.invalidate(group_id, "models")
    await model_config_cache.invalidate(group_id, f"model:{key}")
    await model_config_cache.invalidate("__default__", "models")
    logger.info(
        "[CACHE INVALIDATE] Model config cache invalidated for group %s", group_id
    )
