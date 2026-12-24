"""
Model configuration utilities.

This module provides the default engine model. Per-model request-parameter
checks (reasoning effort, temperature) live in ``core/llm/request_params.py``.
Model rows are read by ``services/settings/models.py``, not here.
"""

from src.utils.databricks_app import DatabricksAppInstallation

# The model used when a spec reaches the engine without one of its own.
#
# Single source of truth for every default: the three execution paths had
# drifted apart — light-agent and flow defaulted to databricks-llama-4-maverick
# while the crew path used a hardcoded "gpt-4o", so in a Databricks-first
# deployment an agent missing an llm silently needed an OPENAI_API_KEY that may
# not exist. The model/schema layers (models/agent.py, schemas/agent.py,
# schemas/crew.py) point here too, so a default can no longer diverge per path.
#
# Gemini 3.8 Flash is the current quality/speed default: it combines strong
# reasoning and tool use with much higher throughput than frontier-only models.
# It is a global endpoint, so deployments using this default must enable
# cross-geography routing in the Databricks workspace.
# Inside Databricks Apps: the installed model (the endpoint the app is granted).
# The old DEFAULT_LLM_MODEL env override is gone.
DEFAULT_ENGINE_MODEL: str = (
    DatabricksAppInstallation.from_env().default_model or "databricks-gemini-3-8-flash"
)
