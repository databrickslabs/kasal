"""
Seed the model_configs table with default model configuration definitions.
"""

import logging
from datetime import datetime
from typing import Any, Dict, Iterable, List, Optional, Tuple

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.db.session import async_session_factory
from src.models.model_config import ModelConfig
from src.seeds.errors import SeederIncomplete
from src.seeds.model_catalog_databricks import DATABRICKS_MODELS
from src.seeds.model_catalog_hosted import (
    ANTHROPIC_MODELS,
    DEEPSEEK_MODELS,
    GEMINI_MODELS,
    KIMI_MODELS,
    OPENAI_MODELS,
    OPENROUTER_MODELS,
)
from src.seeds.model_catalog_self_hosted import (
    CUSTOM_MODELS,
    OLLAMA_MODELS,
    VLLM_MODELS,
)

# Configure logging
logger = logging.getLogger(__name__)

# Define default model configurations, provider by provider (the catalogue order).
DEFAULT_MODELS: Dict[str, Dict[str, Any]] = {
    **OPENAI_MODELS,
    **GEMINI_MODELS,
    **ANTHROPIC_MODELS,
    **OLLAMA_MODELS,
    **DEEPSEEK_MODELS,
    **VLLM_MODELS,
    **KIMI_MODELS,
    **OPENROUTER_MODELS,
    **DATABRICKS_MODELS,
    **CUSTOM_MODELS,
}

# Alias for backwards compatibility - some modules import MODEL_CONFIGS
MODEL_CONFIGS = DEFAULT_MODELS

# Model keys that have been removed from the catalog and must be pruned from the
# DB on seed (the upsert loop alone never deletes). Claude 3 is retired/superseded
# by Claude 4.x (Databricks no longer serves Claude 3.7 Sonnet either).
REMOVED_MODEL_KEYS = [
    # Databricks deprecated this endpoint (returns BAD_REQUEST "This endpoint
    # databricks-gemini-2-5-flash is deprecated"). It was a high-context (1M)
    # fallback candidate, so DatabricksRetryLLM fell back to it and crashed a UCMV
    # flow with a non-retryable BadRequestError. Pruned 2026-09-07.
    "databricks-gemini-2-5-flash",
    # DeepSeek, audited 2026-07-25 against api-docs.deepseek.com/quick_start/pricing.
    # deepseek-chat / deepseek-reasoner were DEPRECATED on 2026/07/24 (they mapped
    # to the non-thinking / thinking variants of deepseek-v4-flash). coder-v2 and
    # v3 predate the v4 API entirely and are not servable. The two v4 models plus
    # the two v3.1 compatibility aliases are all that remain.
    "deepseek-chat",
    "deepseek-reasoner",
    "deepseek-coder-v2",
    "deepseek-v3",
    # OpenAI, audited 2026-07-25 against developers.openai.com/api/docs/models
    # and .../deprecations. Every one of these is retired or has a shutdown date;
    # the GPT-5.6 family (sol/terra/luna) replaces them.
    "gpt-4",  # retired 2026-10-23
    "gpt-4-turbo",
    "gpt-4o",  # retired 2026-10-23
    "gpt-4o-mini",  # retired 2026-10-23
    "gpt-3.5-turbo",  # retired 2026-10-23
    "o1-preview",  # shut down 2025-07-28
    "o1-mini",
    "o3-deep-research",  # shut down 2026-07-23
    "o4-mini-deep-research",  # shut down 2026-07-23
    "gpt-5",  # shuts down 2026-12-11
    "gpt-5.2",  # gpt-5.2-chat-latest shuts down 2026-08-10
    # Anthropic direct API, audited 2026-07-25. The Claude 4.0 dated snapshots are
    # deprecated; Claude 5 (opus/sonnet) + Haiku 4.5 are seeded in their place.
    "claude-opus-4-20250514",
    "claude-sonnet-4",
    "claude-3-5-sonnet-20241022",
    "claude-3-5-haiku-20241022",
    "claude-3-7-sonnet-20250219",
    "claude-3-7-sonnet-20250219-thinking",
    "claude-3-opus-20240229",
    # Gemini, audited 2026-07-25 against ai.google.dev/gemini-api/docs/models.
    # gemini-2.0-flash is shut down; the two -preview ids were preview aliases
    # that Google has since retired in favour of stable 3.5/3.6 releases.
    "gemini-2.0-flash",
    "gemini-3-pro",
    "gemini-3-flash",
    # Kimi (Moonshot), audited 2026-07-25: superseded by the k2.7 coding line and K3.
    "kimi-k2.5",
    "kimi-k2.6",
    "databricks-claude-3-7-sonnet",
    # Databricks deprecated the sonnet-4 endpoint (returns BAD_REQUEST "This
    # endpoint databricks-claude-sonnet-4 is deprecated"). Superseded by
    # sonnet-4-5; all Kasal defaults were repointed there. Prune from seeded DBs.
    "databricks-claude-sonnet-4",
    # (databricks-claude-fable-5 was pruned here while Anthropic's 2026-06-12
    # export-control suspension was in force. The suspension has been lifted —
    # verified 2026-08-05: the endpoint reports READY and serves completions — so
    # it is back in DEFAULT_MODELS and must NOT be listed here, or the seeder
    # would delete it again on every startup.)
    # Audited 2026-06-20 against a serverless test workspace with a
    # hello-world run through Kasal's own LLM path: these Databricks endpoints no
    # longer work — removed/renamed in the workspace, or only support the
    # Responses API (which Kasal's chat-completions path can't use). Pruned so
    # they also leave the model picker on already-seeded DBs.
    "databricks-gemini-3-flash",  # endpoint removed -> use gemini-3-5-flash / gemini-3-1-flash-lite
    "databricks-gemini-3-pro",  # endpoint removed
    "databricks-gpt-5-1-codex-max",  # endpoint removed
    "databricks-gpt-5-1-codex-mini",  # endpoint removed
    "databricks-gemini-2-5-pro",  # removed per request (superseded by gemini-3-5-flash / gemini-3-1-flash-lite)
    "databricks-meta-llama-3-1-405b-instruct",  # NOT_FOUND (pay-per-token disabled)
    # Reasoning model: answers the JSON-only planning prompt with a "thinking"
    # preamble ("1. Analyze the Request: ..."), so crew planning fails with
    # "Could not parse response as JSON". Not suited to one-shot JSON generation.
    "databricks-qwen35-122b-a10b",
    # GPT-OSS reasoning models fail crew runs (reasoning-block / JSON-planning
    # quirks). Pruned per audit.
    "databricks-gpt-oss-120b",
    "databricks-gpt-oss-20b",
    # Retired by Databricks, per its AI models maintenance policy
    # (docs.databricks.com/aws/en/machine-learning/retired-models-policy),
    # checked 2026-12-15. The replacements Databricks recommends are seeded.
    "databricks-gpt-5",  # 2026-12-11 -> databricks-gpt-6-1-sol
    "databricks-gpt-5-mini",  # 2026-12-11 -> databricks-gpt-6-1-terra
    "databricks-gpt-5-nano",  # 2026-12-11, not redirected -> databricks-gpt-6-luna
    "databricks-gemini-3-6-flash",  # 2026-11-19, redirected -> gemini-3-8-flash
    "databricks-deepseek-v4-flash-0731",  # 2026-11-05 -> deepseek-v4-1-flash-1017
    "databricks-deepseek-v4-pro-0813",  # 2026-10-30 -> deepseek-v4-1-flash-1017
    "databricks-inkling",  # 2026-10-30 -> glm-5-3 or kimi-k3
    "databricks-kimi-k2-7-code",  # 2026-10-30 -> kimi-k3
]


async def _global_rows_by_key(
    session: AsyncSession, keys: Iterable[str]
) -> Dict[str, ModelConfig]:
    """The global row for each key, read in ONE query.

    The pick is the lowest-id global row per key.
    """
    result = await session.execute(
        select(ModelConfig)
        .where(ModelConfig.key.in_(list(keys)), ModelConfig.group_id.is_(None))
        .order_by(ModelConfig.id)
    )
    rows: Dict[str, ModelConfig] = {}
    for row in result.scalars():
        rows.setdefault(row.key, row)
    return rows


def _enabled_by_default(model_data: dict) -> bool:
    """Whether a newly seeded model starts enabled.

    Databricks-provider models do, except the ones Databricks serves only
    through Unity Gateway (their ``name`` is the ``system.ai.*`` model service
    name). Those need ``DatabricksConfig.ai_gateway_enabled``, which is off by
    default; enabled without it, every call fails with a fatal 4xx and
    DatabricksRetryLLM quietly falls back to another model, so a run "on"
    such a model is answered by a different one. An admin enables them after
    turning the gateway on. Existing rows keep the admin's choice.
    """
    if model_data.get("provider") != "databricks":
        return False
    return not str(model_data.get("name", "")).startswith("system.ai.")


# Required fields for a valid model config
_REQUIRED_FIELDS = [
    "name",
    "temperature",
    "provider",
    "context_window",
    "max_output_tokens",
]


def _catalogue() -> Dict[str, dict]:
    """The models to seed: ``DEFAULT_MODELS``, plus this installation's default model."""
    from src.utils.databricks_app import DatabricksAppInstallation

    models = dict(DEFAULT_MODELS)
    installed_model = DatabricksAppInstallation.from_env().default_model
    if installed_model and installed_model not in models:
        # Custom serving endpoints are not necessarily in the bundled
        # catalogue. Register the selected endpoint so the default is
        # also selectable and resolves as Databricks on every path.
        models[installed_model] = {
            "name": installed_model,
            "provider": "databricks",
            "temperature": 0.7,
            "context_window": 16000,
            "max_output_tokens": 2048,
        }
    return models


def _validation_error(model_key: str, model_data: dict) -> Optional[str]:
    """Why a model definition cannot be seeded, or None when it can."""
    # Validate model data structure
    missing_fields = [field for field in _REQUIRED_FIELDS if field not in model_data]
    if missing_fields:
        return f"Model {model_key} is missing required fields: {missing_fields}"

    # Validate data types
    if not isinstance(model_data["temperature"], (int, float)):
        return f"Model {model_key}: temperature must be a number"
    if not isinstance(model_data["context_window"], int):
        return f"Model {model_key}: context_window must be an integer"
    if not isinstance(model_data["max_output_tokens"], int):
        return f"Model {model_key}: max_output_tokens must be an integer"
    return None


def _refresh_row(existing_model: ModelConfig, model_data: dict) -> None:
    """Bring a catalogue model's existing GLOBAL row up to this release's definition.

    A catalog model's definition ships with each release: a corrected limit
    (27ff4315 cut an output cap to stop 400s) must reach existing installs. So an
    admin's edit to these fields is reset on boot; that is accepted. `enabled` stays
    the admin's (forcing it switched off every self-hosted model), as do the endpoint
    keys in params (merge_seed_params) and the thinking settings.
    """
    from src.services.llm.endpoints import merge_seed_params

    existing_model.name = model_data["name"]
    existing_model.provider = model_data["provider"]
    existing_model.temperature = model_data["temperature"]
    existing_model.context_window = model_data["context_window"]
    existing_model.max_output_tokens = model_data["max_output_tokens"]
    existing_model.extended_thinking = model_data.get("extended_thinking", False)
    existing_model.params = merge_seed_params(
        model_data.get("params"), existing_model.params
    )
    existing_model.unsupported_params = model_data.get("unsupported_params")
    existing_model.updated_at = datetime.now().replace(tzinfo=None)


def _new_row(model_key: str, model_data: dict) -> ModelConfig:
    """A new GLOBAL row - only Databricks-provider models are enabled by default."""
    return ModelConfig(
        key=model_key,
        name=model_data["name"],
        provider=model_data["provider"],
        temperature=model_data["temperature"],
        context_window=model_data["context_window"],
        max_output_tokens=model_data["max_output_tokens"],
        extended_thinking=model_data.get("extended_thinking", False),
        params=model_data.get("params"),
        unsupported_params=model_data.get("unsupported_params"),
        enabled=_enabled_by_default(model_data),
        created_at=datetime.now().replace(tzinfo=None),
        updated_at=datetime.now().replace(tzinfo=None),
    )


class _CatalogueSeeder:
    """Upserts the catalogue's GLOBAL rows in one session, and counts what it did."""

    def __init__(self, session: AsyncSession) -> None:
        self.session = session
        self.existing_rows: Dict[str, ModelConfig] = {}
        self.added = 0
        self.updated = 0
        self.skipped = 0
        self.errors = 0

    async def read_existing(self, models: Dict[str, dict]) -> List[Tuple[str, dict]]:
        """Read the existing GLOBAL rows; returns the models to upsert (none when the
        read failed, each of them then counted as an error)."""
        try:
            self.existing_rows = await _global_rows_by_key(self.session, models.keys())
            return list(models.items())
        except Exception as lookup_error:  # noqa: BLE001 — per model
            # Each model's lookup would have failed the same way: count them.
            logger.exception("Error reading existing model configs: %s", lookup_error)
            self.errors += len(models)
            return []

    def seed_model(self, model_key: str, model_data: dict) -> None:
        """Validate one model's definition and upsert its GLOBAL row."""
        try:
            error = _validation_error(model_key, model_data)
            if error:
                logger.error(error)
                self.errors += 1
                return
            self._upsert(model_key, model_data)
        except Exception as model_error:
            logger.error(f"Error processing model {model_key}: {str(model_error)}")
            self.errors += 1

    def _upsert(self, model_key: str, model_data: dict) -> None:
        # Upsert the GLOBAL row only. A key-only lookup could land on
        # a workspace's override and rewrite it instead.
        existing_model = self.existing_rows.get(model_key)

        if existing_model and model_key not in DEFAULT_MODELS:
            # Preserve administrator-tuned limits for a custom endpoint.
            return
        if existing_model:
            _refresh_row(existing_model, model_data)
            logger.debug(f"Updating existing model: {model_key}")
            self.updated += 1
        else:
            self.session.add(_new_row(model_key, model_data))
            logger.debug(f"Adding new model: {model_key}")
            self.added += 1


async def _retired_rows_by_key(session: AsyncSession) -> Dict[str, list]:
    """Every row of each retired key, read in ONE query ({} when the read failed)."""
    # One query for every retired key, grouped per key below.
    stale_by_key: Dict[str, list] = {key: [] for key in REMOVED_MODEL_KEYS}
    try:
        stale_result = await session.execute(
            select(ModelConfig).where(ModelConfig.key.in_(REMOVED_MODEL_KEYS))
        )
        for stale in stale_result.scalars().all():
            stale_by_key[stale.key].append(stale)
    except Exception as prune_error:  # noqa: BLE001 — best effort
        logger.warning("Could not prune retired models: %s", prune_error)
        stale_by_key = {}
    return stale_by_key


async def _prune_retired_models(session: AsyncSession) -> int:
    """Delete the retired models; returns how many keys had rows to delete.

    Prune retired models (e.g. Claude 3) from existing installations — the upsert
    loop never deletes, so removed keys would linger. Every row of the key goes,
    workspace overrides included (as delete_by_key does): an override of a retired
    model would still resolve, with no catalog row left to delete it through.
    Resilient per-key: a prune failure must never break seeding.
    """
    models_removed = 0
    stale_by_key = await _retired_rows_by_key(session)
    for removed_key in REMOVED_MODEL_KEYS:
        try:
            stale_rows = stale_by_key.get(removed_key, [])
            for stale in stale_rows:
                await session.delete(stale)
            if stale_rows:
                models_removed += 1
                logger.debug(f"Removed retired model: {removed_key}")
        except Exception as prune_error:
            logger.warning(f"Could not prune model {removed_key}: {str(prune_error)}")
    return models_removed


async def seed_async() -> None:
    """Seed model configurations into the database using async session."""
    logger.info("Seeding model_configs table (async)...")

    # Use single session for all models to improve performance
    async with async_session_factory() as session:
        seeder = _CatalogueSeeder(session)
        try:
            # Process each model configuration using upsert approach
            models = _catalogue()
            for model_key, model_data in await seeder.read_existing(models):
                seeder.seed_model(model_key, model_data)

            models_removed = await _prune_retired_models(session)

            # Commit all changes at once
            await session.commit()
            logger.info(
                f"Model configs seeding summary: Added {seeder.added}, Updated {seeder.updated}, Removed {models_removed}, Skipped {seeder.skipped}, Errors {seeder.errors}"
            )

        except Exception as e:
            logger.error(f"Error seeding model configs: {str(e)}")
            await session.rollback()
            raise

    # Raised after the commit: the valid models are kept, the run still fails.
    # A retired-model prune failure above is NOT counted — it is best-effort.
    if seeder.errors:
        raise SeederIncomplete("model_configs", seeder.errors, len(models))


async def seed() -> None:
    """Main entry point for seeding model configurations."""
    logger.info("Starting model configs seeding process...")
    try:
        await seed_async()
        logger.info("Model configs seeding completed successfully")
    except Exception as e:
        logger.error(f"Error seeding model configs: {str(e)}")
        import traceback

        logger.error(f"Model configs seeding traceback: {traceback.format_exc()}")
        # Re-raise: the runner still runs the other seeders, then reports this.
        raise


# For backwards compatibility or direct command-line usage
if __name__ == "__main__":  # pragma: no cover
    import asyncio

    asyncio.run(seed())
