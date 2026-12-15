"""The metric-view YAML specs a deploy takes: from the flow or a manual upload, and the
catalog remap applied to them.

``resolve_yaml_specs`` picks the specs (a manual ``yaml_specs_json`` wins over the flow's
``ucmv_output``). ``apply_catalog_remap`` replaces source catalog names in every spec, and the
source-layer deploy applies the same remap to its DDL so both sides name the same catalogs.
"""

from __future__ import annotations

import json
import logging
import re as _re
from collections.abc import Mapping
from typing import Optional

from src.services.tools.metric_view_utils.raw_fields import as_map

logger = logging.getLogger(__name__)


def resolve_yaml_specs(
    yaml_raw: object, ucmv_raw: object
) -> tuple[dict[str, object], Optional[str]]:
    """Pick the YAML specs to deploy: a manual ``yaml_specs_json`` upload wins
    over the flow-injected ``ucmv_output``. Returns ``(specs, error)``."""
    yaml_specs: dict[str, object] = {}
    # 1. Manual upload takes priority (explicit override)
    if yaml_raw and yaml_raw != "{}":
        try:
            parsed = json.loads(yaml_raw) if isinstance(yaml_raw, str) else yaml_raw
            if isinstance(parsed, dict) and parsed:
                yaml_specs = dict(parsed)
                logger.info(
                    "[MVDeployer] Using manual yaml_specs_json: %s views",
                    len(yaml_specs),
                )
        except json.JSONDecodeError as e:
            return {}, f"Invalid JSON in yaml_specs_json: {e}"

    # 2. Fall back to flow-injected ucmv_output
    if not yaml_specs and ucmv_raw:
        try:
            ucmv = json.loads(ucmv_raw) if isinstance(ucmv_raw, str) else ucmv_raw
        except json.JSONDecodeError as e:
            logger.warning("[MVDeployer] Could not parse ucmv_output: %s", e)
        else:
            if isinstance(ucmv, Mapping):
                yaml_dict = as_map(ucmv).get("yaml")
                if isinstance(yaml_dict, dict):
                    yaml_specs = dict(yaml_dict)
                logger.info(
                    "[MVDeployer] Using flow ucmv_output: %s views",
                    len(yaml_specs),
                )
            else:
                logger.warning(
                    "[MVDeployer] Could not parse ucmv_output: not a JSON object"
                )
    return yaml_specs, None


def apply_catalog_remap(
    yaml_specs: dict[str, object], remap_raw: object
) -> dict[str, object]:
    """Replace source catalog names in every YAML spec (best-effort: a failure
    logs a warning and leaves the specs untouched)."""
    if not remap_raw:
        return yaml_specs
    try:
        remap = json.loads(remap_raw) if isinstance(remap_raw, str) else remap_raw
        if isinstance(remap, dict):
            # SEC #7: validate both sides are plain (optionally dotted)
            # identifiers before a blind substring replace into the YAML —
            # config/agent-supplied new_cat must not inject arbitrary text.
            _ident = _re.compile(r"^[A-Za-z_][\w]*(?:\.[A-Za-z_][\w]*)*$")
            safe_remap = {
                old: new
                for old, new in remap.items()
                if isinstance(old, str)
                and isinstance(new, str)
                and _ident.match(old)
                and _ident.match(new)
            }
            dropped = set(remap) - set(safe_remap)
            if dropped:
                logger.warning(
                    "[MVDeployer] Ignoring catalog_remap entries with "
                    "non-identifier values: %s",
                    sorted(dropped),
                )
            remapped: dict[str, object] = {}
            for k, v in yaml_specs.items():
                text = v
                for old_cat, new_cat in safe_remap.items():
                    if not isinstance(text, str):
                        raise TypeError(f"YAML spec {k!r} is not text")
                    text = text.replace(old_cat, new_cat)
                remapped[k] = text
            logger.info("[MVDeployer] Applied catalog remap: %s", safe_remap)
            return remapped
    except Exception as e:
        logger.warning(
            "[MVDeployer] Could not apply catalog_remap: %s", e, exc_info=True
        )
    return yaml_specs
