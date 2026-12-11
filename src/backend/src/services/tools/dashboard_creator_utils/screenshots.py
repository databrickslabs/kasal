"""Screenshot comparison of a report: Power BI page images against Lakeview page images.

Off unless the dashboard creator's ``screenshot_comparison`` setting is on: it costs one
Export To File job and one vision-model call per page.

* Power BI side: each page is exported as a PNG (``page_export``).
* Lakeview side: this tool has no supported way to render an AI/BI dashboard page to an
  image from the backend, so the image is an input (``lakeview_page_images_json``,
  ``{page display name: base64 PNG}``). Without it the page is reported as not compared,
  with whether the Power BI image could be exported.
* Comparison: one vision-model call per page that has both images (``page_compare``).
  An image that shows nothing (one colour) is not sent: Export To File answers with a blank
  page when the report does not render, and comparing it would say nothing (``png_check``).

Every failure (no credentials, export refused, no capacity, model error) is an entry with
``status: not_compared`` and a reason. Nothing here raises, and nothing changes the dashboard.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Mapping

import httpx

from .page_compare import (
    Comparison,
    Complete,
    compare_page,
    complete_with_images,
    not_compared,
)
from .page_export import Client, ExportRefused, Sleep, export_pages, list_pages
from .png_check import is_blank_png

logger = logging.getLogger(__name__)

REPORT = "(report)"
NO_LAKEVIEW_IMAGE = (
    "no Lakeview page image: a dashboard page cannot be rendered to an image from the "
    "backend; supply the page's PNG in lakeview_page_images_json"
)
BLANK_POWERBI_IMAGE = (
    "the Power BI export is a blank image: the report page did not render in the "
    "export (open the report in Power BI to see whether it loads)"
)
BLANK_LAKEVIEW_IMAGE = "the supplied Lakeview page image is blank (one colour)"
_HTTP_TIMEOUT_S = 60.0


def _key(name: str) -> str:
    return " ".join(str(name).split()).casefold()


def _summary(comparisons: list[Comparison]) -> dict[str, object]:
    kinds: dict[str, int] = {}
    compared = 0
    for entry in comparisons:
        compared += entry.get("status") == "compared"
        rows = entry.get("differences")
        for row in rows if isinstance(rows, list) else []:
            kind = str(row.get("kind")) if isinstance(row, dict) else "other"
            kinds[kind] = kinds.get(kind, 0) + 1
    return {
        "pages": len(comparisons),
        "compared": compared,
        "not_compared": len(comparisons) - compared,
        "differences_by_kind": dict(sorted(kinds.items())),
    }


def comparison_report(comparisons: list[Comparison]) -> dict[str, object]:
    """The ``screenshot_comparison`` block of the tool output."""
    return {"summary": _summary(comparisons), "pages": comparisons}


async def _token(powerbi_config: Mapping[str, object]) -> str:
    from src.services.tools.powerbi_auth_utils import (
        get_powerbi_access_token_from_config,
    )

    return await get_powerbi_access_token_from_config(dict(powerbi_config))


async def _compare(
    client: Client,
    token: str,
    workspace_id: str,
    report_id: str,
    report_pages: list[tuple[str, str]],
    dashboard_pages: list[str],
    lakeview_images: Mapping[str, bytes],
    model: str,
    complete: Complete,
    sleep: Sleep,
) -> list[Comparison]:
    pages = report_pages or await list_pages(client, token, workspace_id, report_id)
    rebuilt = {_key(name) for name in dashboard_pages}
    lakeview = {_key(name): png for name, png in lakeview_images.items()}
    wanted = [(pid, name) for pid, name in pages if _key(name) in rebuilt]
    comparisons: list[Comparison] = [
        not_compared(
            name,
            "the page has no rebuilt dashboard page",
            powerbi=False,
            lakeview=False,
        )
        for _, name in pages
        if _key(name) not in rebuilt
    ]
    images = await export_pages(
        client, token, workspace_id, report_id, wanted, sleep=sleep
    )
    for image in images:
        other = lakeview.get(_key(image.page_name), b"")
        if not image.png:
            entry = not_compared(
                image.page_name, image.reason, powerbi=False, lakeview=bool(other)
            )
        elif is_blank_png(image.png):
            entry = not_compared(
                image.page_name,
                BLANK_POWERBI_IMAGE,
                powerbi=False,
                lakeview=bool(other),
            )
        elif not other:
            entry = not_compared(
                image.page_name, NO_LAKEVIEW_IMAGE, powerbi=True, lakeview=False
            )
        elif is_blank_png(other):
            entry = not_compared(
                image.page_name, BLANK_LAKEVIEW_IMAGE, powerbi=True, lakeview=False
            )
        else:
            entry = await compare_page(
                image.page_name, image.png, other, model, complete
            )
        comparisons.append(entry)
    return comparisons


async def compare_report_pages(
    *,
    powerbi_config: Mapping[str, object],
    workspace_id: str,
    report_id: str,
    report_pages: list[tuple[str, str]],
    dashboard_pages: list[str],
    lakeview_images: Mapping[str, bytes],
    model: str,
    client: Client | None = None,
    complete: Complete = complete_with_images,
    sleep: Sleep = asyncio.sleep,
) -> list[Comparison]:
    """One entry per Power BI page: its differences, or why it was not compared.

    ``report_pages`` is ``(page id, display name)`` from the report definition; when empty
    the pages are listed through the REST API. ``client`` is for tests; by default an
    ``httpx.AsyncClient`` is opened for the run.
    """

    def refused(reason: str) -> list[Comparison]:
        return [not_compared(REPORT, reason, powerbi=False, lakeview=False)]

    if not workspace_id or not report_id:
        return refused(
            "screenshot comparison needs the Power BI workspace_id and report_id"
        )
    try:
        token = await _token(powerbi_config)
    except Exception as error:  # a report entry, never a failed run
        logger.warning("screenshot comparison: no Power BI token", exc_info=True)
        return refused(f"no Power BI access token ({type(error).__name__})")
    args = (workspace_id, report_id, report_pages, dashboard_pages)
    rest = (lakeview_images, model, complete, sleep)
    try:
        if client is not None:
            return await _compare(client, token, *args, *rest)
        async with httpx.AsyncClient(timeout=_HTTP_TIMEOUT_S) as owned:
            return await _compare(owned, token, *args, *rest)
    except (ExportRefused, ValueError) as error:
        return refused(str(error))
    except (httpx.HTTPError, OSError) as error:
        return refused(f"Power BI REST call failed ({type(error).__name__})")


def run_comparison(
    *,
    powerbi_config: Mapping[str, object],
    workspace_id: str,
    report_id: str,
    report_pages: list[tuple[str, str]],
    dashboard_pages: list[str],
    lakeview_images: Mapping[str, bytes],
    model: str,
    timeout: float = 1800,
) -> list[Comparison]:
    """:func:`compare_report_pages` from synchronous code (the tool's ``_run``), on its own
    event loop with the caller's context. A timeout is one reasoned entry."""
    from src.services.tools.async_bridge import run_async_with_context

    try:
        return run_async_with_context(
            compare_report_pages(
                powerbi_config=powerbi_config,
                workspace_id=workspace_id,
                report_id=report_id,
                report_pages=report_pages,
                dashboard_pages=dashboard_pages,
                lakeview_images=lakeview_images,
                model=model,
            ),
            timeout=timeout,
        )
    except TimeoutError:
        reason = f"screenshot comparison timed out after {int(timeout)}s"
        return [not_compared(REPORT, reason, powerbi=False, lakeview=False)]
