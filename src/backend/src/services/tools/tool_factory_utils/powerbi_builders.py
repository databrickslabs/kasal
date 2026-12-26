"""The Power BI tools, built from their merged configuration as is.

What is logged: the ids a config names (cut short) and whether the service
principal's credentials are all there, never a secret. A tool that fails to
build raises; ``ToolFactory`` logs the error with its traceback.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from typing import Callable, Dict, Optional, Tuple

from src.services.tools.base import BaseTool

logger = logging.getLogger(__name__)

MEASURE_CONVERSION = "Measure Conversion Pipeline"
HIERARCHIES = "Power BI Hierarchies Tool"
FIELD_PARAMETERS = "Power BI Field Parameters & Calculation Groups Tool"
CONNECTOR = "PowerBIConnectorTool"

POWERBI_TOOLS = frozenset(
    {MEASURE_CONVERSION, HIERARCHIES, FIELD_PARAMETERS, CONNECTOR}
)

# The fields logged per tool, and how many characters of each (None: all of it).
_SP_FIELDS: Tuple[Tuple[str, Optional[int]], ...] = (
    ("workspace_id", 30),
    ("dataset_id", 30),
    ("tenant_id", 20),
    ("client_id", 20),
    ("target_catalog", None),
    ("target_schema", None),
)
_LOGGED_FIELDS: Dict[str, Tuple[Tuple[str, Optional[int]], ...]] = {
    MEASURE_CONVERSION: (
        ("inbound_connector", None),
        ("outbound_format", None),
        ("powerbi_semantic_model_id", 30),
        ("powerbi_group_id", 30),
        ("powerbi_client_id", 20),
        ("powerbi_tenant_id", 20),
    ),
    HIERARCHIES: _SP_FIELDS,
    FIELD_PARAMETERS: _SP_FIELDS,
}

# The service principal fields a tool needs, all of them set.
_SP_CREDENTIALS = (
    "workspace_id",
    "dataset_id",
    "client_id",
    "tenant_id",
    "client_secret",
)
_CREDENTIALS: Dict[str, Tuple[str, ...]] = {
    MEASURE_CONVERSION: (
        "powerbi_semantic_model_id",
        "powerbi_group_id",
        "powerbi_client_id",
        "powerbi_tenant_id",
        "powerbi_client_secret",
    ),
    HIERARCHIES: _SP_CREDENTIALS,
    FIELD_PARAMETERS: _SP_CREDENTIALS,
}

# The keys whose base → override → merged values are logged (a secret masked).
_MEASURE_CONVERSION_CHECKED = (
    "inbound_connector",
    "outbound_format",
    "powerbi_semantic_model_id",
    "powerbi_group_id",
)
_FIELD_PARAMETERS_CHECKED = (
    "workspace_id",
    "dataset_id",
    "tenant_id",
    "client_id",
    "client_secret",
    "mode",
)


def _shown(value: object, absent: str, key: str) -> object:
    """``value`` for the log, ``***`` for a set secret."""
    if "secret" in key.lower() and value and value != absent:
        return "***"
    return value


def log_override_check(
    tool_name: str,
    base_config: Mapping[str, object],
    override: Optional[Mapping[str, object]],
    merged: Mapping[str, object],
) -> None:
    """Log, for the tools whose override has gone missing before, each checked
    key's base, override and merged value."""
    if tool_name == MEASURE_CONVERSION and override:
        logger.info("[ToolFactory] %s - Verifying override was applied:", tool_name)
        keys = [key for key in _MEASURE_CONVERSION_CHECKED if key in override]
    elif tool_name == FIELD_PARAMETERS:
        logger.info("[ToolFactory] %s - Verifying config:", tool_name)
        keys = list(_FIELD_PARAMETERS_CHECKED)
    else:
        return
    for key in keys:
        base_val = _shown(base_config.get(key, "NOT IN BASE"), "NOT IN BASE", key)
        override_val = _shown(
            (override or {}).get(key, "NOT IN OVERRIDE"), "NOT IN OVERRIDE", key
        )
        merged_val = _shown(merged.get(key, "NOT IN MERGED"), "NOT IN MERGED", key)
        logger.info(
            "[ToolFactory]   %s: base='%s' → override='%s' → merged='%s'",
            key,
            base_val,
            override_val,
            merged_val,
        )


def _preview(value: object, length: Optional[int]) -> str:
    if length is None:
        return str(value) if value is not None else "NOT SET"
    return f"{str(value)[:length]}..." if value else "NOT SET..."


def build_powerbi_tool(
    tool_name: str,
    tool_class: Callable[..., BaseTool],
    tool_config: Dict[str, object],
    result_as_answer: bool,
) -> BaseTool:
    """A Power BI tool takes its merged configuration as keyword arguments."""
    tool_config["result_as_answer"] = result_as_answer
    fields = _LOGGED_FIELDS.get(tool_name)
    if fields is None:
        logger.info("%s config keys: %s", tool_name, sorted(tool_config))
        return tool_class(**tool_config)

    logger.info("[ToolFactory] Creating %s with merged config", tool_name)
    for key, length in fields:
        shown = (
            tool_config.get(key, "NOT SET") if length is None else tool_config.get(key)
        )
        logger.info("[ToolFactory]   - %s: %s", key, _preview(shown, length))
    has_credentials = all(tool_config.get(key) for key in _CREDENTIALS[tool_name])
    logger.info(
        "[ToolFactory]   - Service Principal credentials present: %s", has_credentials
    )
    tool_instance = tool_class(**tool_config)
    logger.info("[ToolFactory] ✓ Successfully created %s instance", tool_name)
    return tool_instance
