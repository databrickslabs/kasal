"""The workspace-overridable A2UI settings, as pure values.

Split out of ``settings.py`` so the modules that only need the override rules
(the UI config schema validator and the UI config service) do not import the
settings module, which reads the workspace's UI config. That read is what made
``settings`` <-> ``services.settings.ui`` <-> ``schemas.ui_config`` a cycle.

Nothing here touches the database. ``settings.py`` re-exports these names, so
existing ``a2ui.settings`` call sites are unchanged.
"""

import json
from typing import Dict, Optional

from src.services.settings import engine_settings
from src.services.settings.engine_settings import Scalar

OVERRIDABLE = (
    "a2ui_early",
    "a2ui_streaming",
    "a2ui_stream_interval_ms",
    "a2ui_compose_retries",
    "a2ui_compose_timeout",
)


def _parse(raw: Optional[str]) -> Dict[str, object]:
    if not raw:
        return {}
    try:
        data = json.loads(raw)
    except (TypeError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


def validate_overrides(raw: Optional[str]) -> Optional[str]:
    """Reject unknown keys and out-of-range values; ``None``/``""``/``{}`` clear."""
    if raw is None or raw.strip() in ("", "{}"):
        return None
    try:
        data = json.loads(raw)
    except ValueError as exc:
        raise ValueError(f"settings_json is not valid JSON: {exc}") from exc
    if not isinstance(data, dict):
        raise ValueError("settings_json must be a JSON object")
    for key, value in data.items():
        if key not in OVERRIDABLE:
            raise ValueError(f"'{key}' cannot be set per workspace")
        spec = engine_settings.SETTINGS[key]
        if isinstance(spec.default, bool) != isinstance(value, bool):
            raise ValueError(f"'{key}' has the wrong type")
        if engine_settings.parse(key, str(value)) is None:
            raise ValueError(
                f"'{key}' must be from {spec.minimum:g} to {spec.maximum:g}"
            )
    return json.dumps(data, sort_keys=True) if data else None


def system_defaults() -> Dict[str, Scalar]:
    """The system-wide values of every workspace-overridable setting."""
    return {key: engine_settings.setting(key) for key in OVERRIDABLE}


def effective(settings_json: Optional[str] = None) -> Dict[str, Scalar]:
    """System defaults with this workspace's valid overrides applied."""
    values: Dict[str, Scalar] = {
        key: engine_settings.setting(key) for key in OVERRIDABLE
    }
    values["a2ui_enabled"] = engine_settings.setting("a2ui_enabled")
    for key, value in _parse(settings_json).items():
        if key in OVERRIDABLE:
            parsed = engine_settings.parse(key, str(value))
            if parsed is not None:
                values[key] = parsed
    return values
