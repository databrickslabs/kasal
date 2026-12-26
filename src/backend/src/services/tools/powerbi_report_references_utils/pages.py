"""Report and page metadata parsed from a Fabric report definition (PBIR), plus report and page URLs."""

import logging
from collections.abc import Mapping, Sequence
from typing import List

from src.services.powerbi.pbir_pages import is_pages_metadata, page_order

from .json_fields import (
    as_id,
    as_object,
    as_text,
    decode_part,
    embedded_pages,
    part_path,
    segment_after,
)
from .records import PageRecord

logger = logging.getLogger(__name__)


def build_report_url(workspace_id: str, report_id: str) -> str:
    """Build the Power BI report URL."""
    return f"https://app.powerbi.com/groups/{workspace_id}/reports/{report_id}"


def build_page_url(workspace_id: str, report_id: str, page_id: str) -> str:
    """Build the Power BI report page URL (a classic page name has the prefix)."""
    url = build_report_url(workspace_id, report_id)
    if not page_id:
        return url
    prefix = "" if page_id.startswith("ReportSection") else "ReportSection"
    return f"{url}/{prefix}{page_id}"


def _is_report_json(path: str) -> bool:
    lowered = path.lower()
    return lowered == "report.json" or lowered.endswith("/report.json")


def parse_report_info(
    report_parts: Sequence[Mapping[str, object]],
) -> Mapping[str, object]:
    """Parse report.json to get report metadata."""
    for part in report_parts:
        path = part_path(part)
        if path == "definition/report.json" or path.endswith("/report.json"):
            try:
                return decode_part(part)
            except ValueError as e:
                logger.warning("Error parsing report.json: %s", e)
    return {}


def _is_page_file(path: str) -> bool:
    """A page's own JSON: ``.../pages/{id}/page.json`` or another ``/pages/`` JSON
    that is not a visual."""
    lowered = path.lower()
    return (
        "/pages/" in lowered and lowered.endswith(".json") and "visual" not in lowered
    ) or lowered.endswith("/page.json")


def _page_id_from_path(path: str) -> str:
    """The segment after ``pages``; else the folder that holds the file."""
    path_parts = path.split("/")
    page_id = segment_after(path_parts, ("pages", "Pages"))
    if page_id is not None:
        return page_id
    return path_parts[-2] if len(path_parts) >= 2 else "unknown"


def _page_record(
    page_id: str, page_data: Mapping[str, object], ordinal: int
) -> PageRecord:
    name = as_text(page_data.get("name"), page_id)
    return {
        "id": page_id,
        "name": name,
        "displayName": as_text(page_data.get("displayName"), name),
        "ordinal": ordinal,
        "config": page_data,
    }


def _ordinal(value: object, default: int) -> int:
    return value if isinstance(value, int) else default


def parse_pages(report_parts: Sequence[Mapping[str, object]]) -> List[PageRecord]:
    """Parse page definitions from PBIR structure.

    Supports two PBIR formats:
    1. Separate files: definition/pages/{pageId}/page.json
    2. Embedded in report.json: pages array inside the report.json file
    """
    pages: List[PageRecord] = []
    order = page_order(report_parts)

    # Method 1: separate page.json files (pages.json lists the pages, it is not one)
    for part in report_parts:
        path = part_path(part)
        if is_pages_metadata(path) or not _is_page_file(path):
            continue
        try:
            page_data = decode_part(part)
        except ValueError as e:
            logger.warning("Error parsing page from %s: %s", path, e)
            continue
        page_id = _page_id_from_path(path)
        ordinal = order.get(page_id, _ordinal(page_data.get("ordinal"), 0))
        pages.append(_page_record(page_id, page_data, ordinal))

    # Method 2: If no pages found, try parsing from report.json (embedded format)
    if not pages:
        logger.info(
            "[_parse_pages] No separate page files found, trying embedded format in report.json"
        )
        pages = parse_pages_from_report_json(report_parts)

    if not pages:
        logger.warning(
            "[_parse_pages] No pages found in either format. All paths: %s",
            [part_path(part) for part in report_parts],
        )

    pages.sort(key=lambda p: p["ordinal"])
    return pages


def _log_report_shape(report_data: Mapping[str, object]) -> None:
    """Say what report.json holds when it lists no pages."""
    logger.warning(
        "[_parse_pages_from_report_json] No pages array found. report.json structure: %s",
        list(report_data.keys()),
    )
    for key, value in report_data.items():
        if isinstance(value, list):
            logger.info("  Found array '%s' with %d items", key, len(value))
        elif isinstance(value, dict):
            logger.info("  Found dict '%s' with keys: %s", key, list(value.keys())[:5])


def parse_pages_from_report_json(
    report_parts: Sequence[Mapping[str, object]],
) -> List[PageRecord]:
    """Parse pages embedded in report.json (older PBIR format)."""
    pages: List[PageRecord] = []

    for part in report_parts:
        if not _is_report_json(part_path(part)):
            continue
        try:
            report_data = decode_part(part)
        except ValueError as e:
            logger.warning("Error parsing report.json for pages: %s", e)
            continue
        logger.info(
            "[_parse_pages_from_report_json] Parsing report.json, keys: %s",
            list(report_data.keys()),
        )
        pages_data = embedded_pages(report_data)
        if not pages_data:
            _log_report_shape(report_data)
            continue
        logger.info(
            "[_parse_pages_from_report_json] Found %d pages in report.json",
            len(pages_data),
        )
        for idx, raw_page in enumerate(pages_data):
            if not isinstance(raw_page, dict):
                continue
            page_data = as_object(raw_page)
            page_id = (
                as_id(page_data.get("name"))
                or as_id(page_data.get("id"))
                or f"page_{idx}"
            )
            page = _page_record(
                page_id, page_data, _ordinal(page_data.get("ordinal"), idx)
            )
            pages.append(page)
            logger.info("Found embedded page: %s", page["displayName"])

    return pages
