"""Vendor the shared A2UI composer and frontend renderer into an export.

Live Kasal chat and the exported app draw generative UI with ONE implementation:
the backend composer (``src.services.a2ui``, stdlib-only) and the frontend
renderer (a self-contained React+TS module) are copied verbatim into every
export instead of being forked into second copies.
"""

import asyncio
import json
import logging
from pathlib import Path
from typing import Dict, List, Mapping

import aiofiles

from src.services.a2ui.portable import portable_files as a2ui_portable_files

from .app_template import SKIP_FILES, TEMPLATE_DIR, file_type, list_files

logger = logging.getLogger(__name__)

# The ONE portable A2UI composer (stdlib-only), shared with the live app and
# vendored verbatim into every export so generative UI never forks into a second
# implementation. ``parent.parent`` is ``src/backend/src/services``.
SHARED_A2UI_DIR = Path(__file__).parent.parent / "a2ui"
# The shared frontend A2UI renderer (self-contained React+TS module), vendored
# verbatim into the export so the deployed UI draws surfaces with the SAME renderer
# as Kasal chat. It lives IN the template tree (not the frontend source) so it
# ships with the backend and an export from the DEPLOYED app — which does NOT ship
# the frontend source — still gets it. The canonical source is
# ``src/frontend/src/shared/a2ui``; this committed copy is kept in sync by a test
# (test_a2ui_frontend_vendor_in_sync). See a2ui_frontend_files().
SHARED_A2UI_FRONTEND_DIR = TEMPLATE_DIR / "frontend" / "src" / "a2ui"


async def _bundled_catalog() -> object:
    """The full bundled catalog, for plain exports that resolved none ({} if unreadable)."""
    try:
        async with aiofiles.open(
            SHARED_A2UI_DIR / "catalog.json", "r", encoding="utf-8"
        ) as f:
            return json.loads(await f.read())
    except (OSError, ValueError):
        return {}


async def a2ui_vendor_files(crew_data: Mapping[str, object]) -> List[Dict[str, str]]:
    """Vendor the ONE shared A2UI composer + bake the workspace's resolved config.

    Ships ``agent_server/a2ui/`` = the portable composer (the modules named in
    ``src.services.a2ui.portable.PORTABLE_MODULES``, copied verbatim from
    ``src.services.a2ui``, under a generated stdlib-only ``__init__.py``) plus
    two baked data files: ``catalog.json`` (the
    catalog the composer may use, resolved from this workspace's UIConfig) and
    ``config.json`` ({enabled, directives}). The deployed ``agent.py`` imports
    this module instead of carrying its own copy, so live Kasal chat and the
    exported app share one implementation. Resolution happens in
    CrewExportService via the shared resolvers; here we only fall back to the
    full bundled catalog for plain exports.
    """
    # The package init is generated, never copied: the live one re-exports the
    # runner from ``src``, which an exported app does not have.
    files = await a2ui_portable_files(SHARED_A2UI_DIR)
    catalog = crew_data.get("a2ui_catalog") or await _bundled_catalog()
    config = {
        "enabled": bool(crew_data.get("a2ui_enabled", True)),
        "directives": crew_data.get("a2ui_directives") or {},
    }
    for name, data in (("catalog.json", catalog), ("config.json", config)):
        files.append(
            {
                "path": f"agent_server/a2ui/{name}",
                "content": json.dumps(data, indent=2, ensure_ascii=False),
                "type": "json",
            }
        )
    return files


async def a2ui_frontend_files() -> List[Dict[str, str]]:
    """Vendor the frontend A2UI renderer verbatim into the export.

    Copies the self-contained A2UI module (its own ``lib/`` + ``ui/``, relative
    imports only) to ``frontend/src/a2ui/`` so the deployed app renders surfaces
    with the SAME components Kasal chat uses. The source is the committed copy in
    the template tree (``SHARED_A2UI_FRONTEND_DIR``) — NOT the frontend source —
    so this works even when the export runs inside the DEPLOYED Kasal app, which
    ships the backend but not the frontend source tree. Emitted VERBATIM (the
    token-substituting template walk skips this subtree).
    """
    files: List[Dict[str, str]] = []
    base = SHARED_A2UI_FRONTEND_DIR
    if not await asyncio.to_thread(base.is_dir):
        logger.warning("Shared frontend A2UI module missing: %s", base)
        return files
    for path in await asyncio.to_thread(list_files, base):
        if ".test." in path.name or path.name in SKIP_FILES:
            continue
        rel = path.relative_to(base).as_posix()
        try:
            async with aiofiles.open(path, "r", encoding="utf-8") as f:
                content = await f.read()
        except (UnicodeDecodeError, ValueError):
            logger.warning("Skipping non-text A2UI frontend file: %s", rel)
            continue
        files.append(
            {
                "path": f"frontend/src/a2ui/{rel}",
                "content": content,
                "type": file_type(rel),
            }
        )
    return files
