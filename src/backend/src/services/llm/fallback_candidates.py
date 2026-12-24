"""Load the enabled models a crew may fall back to when its model fails.

Lives beside the handlers that consume it so ``DatabricksRetryLLM`` reads the
candidate list without importing the ``LLMManager`` facade, which imports the
handler back.
"""

import logging
from typing import List

from src.services.llm.handlers.model_fallback import (
    ModelCandidate,
    candidates_from_model_configs,
)

logger = logging.getLogger(__name__)


async def load_fallback_candidates(
    current_model_key: str, group_id: str | None
) -> List[ModelCandidate]:
    """Enabled models usable as fallback targets for ``DatabricksRetryLLM``.

    Returns ModelCandidate(name, context_window) for every enabled model
    other than the current one, restricted to Databricks-served, non-codex
    models — those can be rebuilt and swapped through
    ``configure_kasal_llm`` with the same auth/endpoint. gpt-5-3-codex is
    excluded because it needs the Responses API (different base path).
    """
    from src.db.session import routed_scoped_session
    from src.services.settings.models import ModelConfigService

    try:
        async with routed_scoped_session() as session:
            service = ModelConfigService(session, group_id=group_id)
            models = await service.find_enabled_models()
            return candidates_from_model_configs(models, current_model_key)
    except Exception as e:  # noqa: BLE001 - logged; no fallback is the safe answer
        logger.warning("Could not load fallback model candidates: %s", e)
        return []
