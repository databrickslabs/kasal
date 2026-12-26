"""A run's inputs, injected into a tool's configuration as ``{placeholder}`` values.

A tool configured with ``"report_id": "{report}"`` gets the run's ``report``
input. Only the key and the placeholder name are logged, never the value: a
key-name check missed credentials such as ``api_key``.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Mapping
from typing import Dict, Optional

logger = logging.getLogger(__name__)

_PLACEHOLDER = re.compile(r"\{(\w+)\}")

# Keys of a run's ``inputs`` that are the run's own settings, not user inputs.
# 'planning' is LEGACY-ONLY: Kasal no longer models planning, but payloads saved
# before its removal can still carry the key.
_NON_USER_INPUTS = frozenset(
    {
        "agents_yaml",
        "tasks_yaml",
        "planning",
        "model",
        "execution_type",
        "schema_detection_enabled",
        "process",
        "run_name",
    }
)


def execution_inputs_from(
    config: object, tool_name: str
) -> Optional[Mapping[str, object]]:
    """The run's inputs in a factory config: ``config["inputs"]["inputs"]``, else
    the user keys of ``config["inputs"]``. ``None`` when there are none."""
    if not isinstance(config, dict):
        return None
    inputs = config.get("inputs")
    if not isinstance(inputs, dict):
        return None
    if "inputs" in inputs:
        nested = inputs["inputs"]
        if not isinstance(nested, dict):
            return None
        logger.info(
            "[ToolFactory] Found nested execution_inputs for %s: %s",
            tool_name,
            list(nested.keys()),
        )
        return nested
    user_inputs = {k: v for k, v in inputs.items() if k not in _NON_USER_INPUTS}
    if not user_inputs:
        return None
    logger.info(
        "[ToolFactory] Found direct execution_inputs for %s: %s",
        tool_name,
        list(user_inputs.keys()),
    )
    return user_inputs


def resolve_placeholders(
    tool_config: Dict[str, object], inputs: Mapping[str, object]
) -> int:
    """Replace each ``{name}`` in the config's string values with the input
    ``name``; returns how many were replaced."""
    resolved_count = 0
    for key, value in list(tool_config.items()):
        if not isinstance(value, str) or "{" not in value:
            continue
        placeholders = _PLACEHOLDER.findall(value)
        if not placeholders:
            continue
        resolved_value = value
        for placeholder in placeholders:
            if placeholder in inputs:
                replacement = str(inputs[placeholder])
                resolved_value = resolved_value.replace(
                    f"{{{placeholder}}}", replacement
                )
                logger.info("[ToolFactory RESOLVE] %s: {%s}", key, placeholder)
                resolved_count += 1
        tool_config[key] = resolved_value
    return resolved_count


def apply_execution_inputs(
    config: object, tool_name: str, tool_config: Dict[str, object]
) -> None:
    """Resolve the config's placeholders from the run's inputs, in place."""
    inputs = execution_inputs_from(config, tool_name)
    if not inputs:
        return
    # Keys only: the values can be credentials.
    logger.info(
        "[ToolFactory] ✓ Injected execution_inputs into %s with keys: %s",
        tool_name,
        list(inputs.keys()),
    )
    resolved_count = resolve_placeholders(tool_config, inputs)
    if resolved_count > 0:
        logger.info(
            "[ToolFactory] ✓ Resolved %d placeholders in %s config",
            resolved_count,
            tool_name,
        )
    # Tool constructors don't accept this key and would raise TypeError.
    tool_config.pop("execution_inputs", None)
