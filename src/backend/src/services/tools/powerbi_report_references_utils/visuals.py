"""The visuals of a report, read from its PBIR visual.json parts or the legacy report.json."""

import json
import logging
from collections.abc import Mapping, Sequence
from typing import List, Tuple

from src.services.powerbi.visual_references import visual_type_of

from .json_fields import (
    as_id,
    as_list,
    as_object,
    as_text,
    decode_part,
    embedded_pages,
    part_path,
    segment_after,
)
from .records import VisualRecord

logger = logging.getLogger(__name__)


def _is_visual_file(path: str) -> bool:
    """A visual's JSON: ``.../visuals/{visualId}/visual.json`` (any JSON under ``/visuals/``)."""
    lowered = path.lower()
    return "/visuals/" in lowered and lowered.endswith(".json")


def _visual_from_part(path: str, visual_data: Mapping[str, object]) -> VisualRecord:
    """The visual of one ``visual.json``; its page and visual ids come from the path."""
    path_parts = path.split("/")
    visual_id = segment_after(path_parts, ("visuals", "Visuals"))
    if visual_id is None:  # the folder that holds visual.json
        visual_id = path_parts[-2] if len(path_parts) >= 2 else "unknown"
    return {
        "id": visual_id,
        "page_id": segment_after(path_parts, ("pages", "Pages")),
        "type": visual_type_of(visual_data),
        "name": as_text(visual_data.get("name"), visual_id),
        "config": visual_data,
    }


def parse_visuals(report_parts: Sequence[Mapping[str, object]]) -> List[VisualRecord]:
    """Parse visual definitions from PBIR structure.

    Supports two PBIR formats:
    1. Separate files: definition/pages/{pageId}/visuals/{visualId}/visual.json
    2. Embedded in report.json: visuals inside each page's configuration
    """
    visuals: List[VisualRecord] = []

    # Method 1: Look for separate visual.json files
    for part in report_parts:
        path = part_path(part)
        if not _is_visual_file(path):
            continue
        try:
            visual_data = decode_part(part)
        except ValueError as e:
            logger.warning("Error parsing visual from %s: %s", path, e)
            continue
        visual = _visual_from_part(path, visual_data)
        visuals.append(visual)
        logger.debug(
            "Found visual: %s (type: %s) from path: %s",
            visual["id"],
            visual["type"],
            path,
        )

    # Method 2: If no visuals found, try parsing from report.json (embedded format)
    if not visuals:
        logger.info(
            "[_parse_visuals] No separate visual files found, trying embedded format in report.json"
        )
        visuals = parse_visuals_from_report_json(report_parts)

    logger.info("[_parse_visuals] Found %d visuals total", len(visuals))
    return visuals


def _single_visual_type(config: Mapping[str, object]) -> str:
    return as_text(as_object(config.get("singleVisual")).get("visualType"), "unknown")


def _embedded_type_and_config(
    vis_data: Mapping[str, object], visual_id: str
) -> Tuple[str, Mapping[str, object]]:
    """The type and parsed config of a legacy visual container.

    ``config`` is often a JSON string; a ``visualType`` or ``visual`` body is the
    container itself.
    """
    if "config" in vis_data:
        raw = vis_data.get("config")
        if isinstance(raw, str):
            try:
                parsed = as_object(json.loads(raw))
            except json.JSONDecodeError:
                logger.warning("Failed to parse config for visual %s", visual_id)
                return "unknown", {}
            return _single_visual_type(parsed), parsed
        if isinstance(raw, dict):
            parsed = as_object(raw)
            return _single_visual_type(parsed), parsed
        return "unknown", {}
    if "visualType" in vis_data:
        return as_text(vis_data.get("visualType"), "unknown"), vis_data
    body = vis_data.get("visual")
    if isinstance(body, dict):
        return as_text(as_object(body).get("visualType"), "unknown"), vis_data
    return "unknown", {}


def _embedded_visuals(page_data: Mapping[str, object]) -> List[VisualRecord]:
    """The visual containers of one legacy page."""
    page_id = as_id(page_data.get("name")) or as_id(page_data.get("id")) or None
    key = "visualContainers" if "visualContainers" in page_data else "visuals"
    visuals: List[VisualRecord] = []
    for vis_idx, raw in enumerate(as_list(page_data.get(key))):
        if not isinstance(raw, dict):
            continue
        vis_data = as_object(raw)
        visual_id = (
            as_id(vis_data.get("name"))
            or as_id(vis_data.get("id"))
            or f"visual_{vis_idx}"
        )
        visual_type, parsed_config = _embedded_type_and_config(vis_data, visual_id)
        visuals.append(
            {
                "id": visual_id,
                "page_id": page_id,
                "type": visual_type,
                "name": as_text(vis_data.get("name"), visual_id),
                "config": parsed_config,  # the PARSED config, not the raw container
            }
        )
    return visuals


def parse_visuals_from_report_json(
    report_parts: Sequence[Mapping[str, object]],
) -> List[VisualRecord]:
    """Parse visuals embedded in report.json (older PBIR format)."""
    visuals: List[VisualRecord] = []

    for part in report_parts:
        lowered = part_path(part).lower()
        if lowered != "report.json" and not lowered.endswith("/report.json"):
            continue
        try:
            report_data = decode_part(part)
        except ValueError as e:
            logger.warning(
                "Error parsing report.json for visuals: %s", e, exc_info=True
            )
            continue
        pages_data = embedded_pages(report_data)
        if not pages_data:
            continue
        for raw_page in pages_data:
            if isinstance(raw_page, dict):
                visuals.extend(_embedded_visuals(as_object(raw_page)))
        logger.info(
            "[_parse_visuals_from_report_json] Found %d embedded visuals", len(visuals)
        )

    return visuals
