"""The A2UI runtime settings a run uses: system defaults, workspace overrides.

A system administrator sets the defaults for every workspace (Configuration →
Output design, system scope; ``engine_settings`` rows). A workspace may override
any of :data:`OVERRIDABLE` in its own Output design (``ui_config.settings_json``).
They replaced the A2UI_* environment variables, which a Databricks App never sets.

``a2ui_enabled`` is deliberately NOT overridable: the system switch is a kill
switch (off means off everywhere), and each workspace already has its own on/off
(``ui_config.enabled``).

The pure rules live in ``overrides.py``; this module adds the one lookup that
reads a workspace's config (:func:`for_group`) and re-exports the rules so the
names stay importable from here.
"""

import logging
from typing import Any, Dict, Optional

from src.services.a2ui.overrides import (
    OVERRIDABLE,
    effective,
    system_defaults,
    validate_overrides,
)

logger = logging.getLogger(__name__)

__all__ = [
    "OVERRIDABLE",
    "effective",
    "for_group",
    "system_defaults",
    "validate_overrides",
]


async def for_group(group_id: Optional[str]) -> Dict[str, Any]:
    """:func:`effective` for a workspace, reading its UI config. Never raises."""
    if not group_id:
        return effective()
    try:
        from src.db.session import routed_scoped_session
        from src.services.settings.ui import UIConfigService

        async with routed_scoped_session() as session:
            cfg = await UIConfigService(session, group_id=group_id).get_config()
        return effective(getattr(cfg, "settings_json", None))
    except Exception as exc:  # noqa: BLE001 — formatting must never break a run
        logger.warning("[a2ui] workspace settings unavailable (%s); defaults", exc)
        return effective()
