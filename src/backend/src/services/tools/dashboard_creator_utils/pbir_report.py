"""The Power BI report definition (PBIR parts) the dashboard extras read.

The mapper output carries visuals and slicers only. Bookmarks, drill-through pages and the
page ids the Export To File API needs live in the report definition, so the dashboard
creator takes it as an input (``report_definition_json``) or fetches it from Fabric when
it has a Power BI identity, a workspace id and a report id.

Accepted shapes of the input, as JSON text or already parsed:

* ``{"definition": {"parts": [...]}}`` or ``{"parts": [...]}`` (the ``getDefinition`` reply),
* a list of parts ``[{"path", "payload"}]`` (payload base64 or plain JSON),
* ``{"<path>": <content>}`` (a decoded part map).

A PBIR-Legacy definition (one ``report.json`` with ``sections``) is converted to the PBIR
layout first, with the converter the other report readers use.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import json
import logging
from collections.abc import Mapping

from src.services.powerbi import legacy_report
from src.services.powerbi.scope.parts import PartTree

logger = logging.getLogger(__name__)

Part = dict[str, object]


def _parts(data: object) -> list[Part] | None:
    """The parts list of a definition, or None when ``data`` is not one."""
    if isinstance(data, Mapping):
        definition = data.get("definition")
        if isinstance(definition, Mapping):
            data = definition
        if isinstance(data, Mapping):
            data = data.get("parts")
    if isinstance(data, list):
        return [dict(p) for p in data if isinstance(p, Mapping) and p.get("path")]
    return None


def _encoded(part: Part) -> Part:
    """``part`` with a base64 payload, the shape the legacy converter decodes."""
    payload = part.get("payload")
    if isinstance(payload, (dict, list)):
        text = json.dumps(payload)
    else:
        text = str(payload or "")
        try:
            base64.b64decode(text, validate=True).decode("utf-8")
            return part
        except (binascii.Error, UnicodeDecodeError, ValueError):
            pass
    encoded = base64.b64encode(text.encode("utf-8")).decode("ascii")
    return {**part, "payload": encoded}


def report_tree(raw: object) -> PartTree:
    """The report definition as a part tree; empty when ``raw`` holds no definition."""
    data = raw
    if isinstance(raw, str):
        try:
            data = json.loads(raw) if raw.strip() else None
        except ValueError:
            return PartTree({})
    parts = _parts(data)
    if parts is None:
        if isinstance(data, Mapping) and any("/" in str(k) for k in data):
            return PartTree({str(path): content for path, content in data.items()})
        return PartTree({})
    try:
        parts = legacy_report.to_pbir_parts([_encoded(p) for p in parts])
    except (binascii.Error, UnicodeDecodeError, ValueError, TypeError):
        logger.debug("report definition: legacy conversion skipped", exc_info=True)
    return PartTree.from_parts(parts)


async def fetch_report_tree(
    powerbi_config: Mapping[str, object], workspace_id: str, report_id: str
) -> tuple[PartTree, str]:
    """``(tree, reason)``: the report definition from Fabric, or an empty tree and why.

    The ``getDefinition`` call and its long-running operation are synchronous
    (``requests``), so they run in a worker thread.
    """
    from src.services.powerbi.fabric_definition import fetch_report_parts
    from src.services.powerbi.ids import report_definition_url
    from src.services.tools.powerbi_auth_utils import (
        get_powerbi_access_token_from_config,
    )

    try:
        url = report_definition_url(workspace_id, report_id)
        token = await get_powerbi_access_token_from_config(dict(powerbi_config))
        parts, _ = await asyncio.to_thread(fetch_report_parts, url, token)
    except Exception as error:  # a coverage entry, never a failed run
        logger.warning("report definition not read", exc_info=True)
        return PartTree({}), f"report definition not read: {type(error).__name__}"
    if not parts:
        return PartTree({}), "report definition has no parts"
    return PartTree.from_parts(parts), ""


def report_pages(tree: PartTree) -> list[tuple[str, str]]:
    """``(page id, display name)`` of the report's pages, tooltip pages left out, in the
    report's page order."""
    from src.services.powerbi.scope.parts import arr
    from src.services.powerbi.scope.report_reachability import load_pages

    pages = {pid: page for pid, page in load_pages(tree).items() if not page.tooltip}
    order = [str(p) for p in arr(tree.json("pages/pages.json"), "pageOrder")]
    ranked = [pid for pid in order if pid in pages]
    ranked += [pid for pid in pages if pid not in ranked]
    return [(pid, pages[pid].name) for pid in ranked]


def load_report(
    definition: object,
    powerbi_config: Mapping[str, object],
    workspace_id: str,
    report_id: str,
) -> tuple[PartTree, dict[str, object]]:
    """The report definition and where it came from: the ``definition`` input when it holds
    one, else Fabric when a Power BI identity and both ids are configured.

    Synchronous (called from the tool's ``_run``); the fetch runs on its own event loop
    with the caller's context.
    """
    from src.services.tools.async_bridge import run_async_with_context
    from src.services.tools.powerbi_auth_utils import validate_auth_config

    if definition:
        tree = report_tree(definition)
        if tree:
            return tree, {"available": True, "source": "report_definition_json"}
        reason = "report_definition_json holds no report definition parts"
        return tree, {"available": False, "source": "", "reason": reason}
    configured, _ = validate_auth_config(dict(powerbi_config))
    if not (configured and workspace_id and report_id):
        reason = (
            "no report definition: pass report_definition_json, or configure a Power BI "
            "identity with workspace_id and report_id"
        )
        return PartTree({}), {"available": False, "source": "", "reason": reason}
    try:
        tree, reason = run_async_with_context(
            fetch_report_tree(powerbi_config, workspace_id, report_id), timeout=300
        )
    except TimeoutError:
        tree, reason = PartTree({}), "report definition not read: timed out"
    if tree:
        return tree, {"available": True, "source": "fabric"}
    return tree, {"available": False, "source": "", "reason": reason}
