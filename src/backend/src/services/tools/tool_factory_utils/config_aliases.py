"""A configuration key a task may spell two ways, e.g. ``spaceId`` or ``space_id``."""

from __future__ import annotations

import logging
from collections.abc import Mapping
from typing import Optional, Tuple

from src.utils.sensitive_data_utils import mask_sensitive_fields

logger = logging.getLogger(__name__)


def pick_alias(
    override: Optional[Mapping[str, object]],
    base: Mapping[str, object],
    names: Tuple[str, str],
) -> Tuple[bool, object]:
    """``(found, value)`` of the first of ``names`` in the override (the task's or
    agent's tool config), then in the tool's base config.

    There is no default: a Genie space or an Agent Bricks endpoint has to be
    configured on the agent or task.
    """
    sources = (("tool_config_override", override or {}), ("base tool_config", base))
    for source, config in sources:
        for name in names:
            if name in config:
                # masked: the helper is safe whatever key it is asked for
                logger.info(
                    "Using %s from %s: %s",
                    name,
                    source,
                    mask_sensitive_fields({name: config[name]}),
                )
                return True, config[name]
    logger.warning(
        "No %s found in tool_config_override or base tool_config", " or ".join(names)
    )
    logger.warning("tool_config keys: %s", list(base.keys()))
    logger.warning(
        "tool_config_override keys: %s",
        list(override.keys()) if override else "None",
    )
    return False, None
