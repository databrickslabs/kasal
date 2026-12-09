"""Power BI report pages as PNG images, through the public Export To File REST API.

``POST .../reports/{report}/ExportTo`` starts an export job, ``GET .../exports/{id}`` reports
its status and ``GET .../exports/{id}/file`` returns the file. One job per page, so each
file is one PNG (several pages in one job come back as a zip; a zip is still read, first
image only).

Export To File needs the report on a capacity and the tenant setting that lets the caller
export reports as images. A page that cannot be exported is returned with a reason; nothing
here raises for a refused or failed export. All calls are asynchronous (``httpx``) and go
through the shared throttling retry.

A job is slow: the service asks for 30 seconds between status calls (``Retry-After``), and a
report that does not render keeps its job running for about nine minutes before it answers
with a blank page (run of 2026-12-09). So a job is waited for up to ``_MAX_WAIT_S``, with
status calls that start close together and settle at the service's interval, and a few
jobs run at a time.
"""

from __future__ import annotations

import asyncio
import io
import logging
import zipfile
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Protocol
from urllib.parse import quote

import httpx

from src.services.powerbi.http_retry import send_with_throttle_retry_async
from src.services.powerbi.ids import POWERBI_API, path_id

logger = logging.getLogger(__name__)

_PNG_MAGIC = b"\x89PNG\r\n\x1a\n"
_ZIP_MAGIC = b"PK"
_POLL_INTERVAL_S = 3.0
_POLL_BACKOFF = 1.5
#: Longest gap between two status calls when the service names none.
_MAX_POLL_INTERVAL_S = 30.0
#: Longest wait for one export job.
_MAX_WAIT_S = 660.0
#: Export jobs running at the same time (the service limits them per capacity; a refusal
#: for too many is retried by the throttling retry).
_CONCURRENT_EXPORTS = 3
_REASON_CHARS = 200
#: Pages exported per run; the rest are reported, not exported.
MAX_PAGES = 20

Sleep = Callable[[float], Awaitable[None]]


class Response(Protocol):
    """What the export reads of an HTTP response (an ``httpx.Response`` qualifies)."""

    @property
    def status_code(self) -> int: ...

    @property
    def headers(self) -> Mapping[str, str]: ...

    @property
    def text(self) -> str: ...

    @property
    def content(self) -> bytes: ...

    def json(self) -> object: ...


class Client(Protocol):
    """The two calls the export makes (an ``httpx.AsyncClient`` qualifies)."""

    async def get(self, url: str, *, headers: Mapping[str, str]) -> Response: ...

    async def post(
        self, url: str, *, headers: Mapping[str, str], json: object
    ) -> Response: ...


@dataclass(frozen=True)
class PageImage:
    """One exported page: ``png`` is empty when the export failed, ``reason`` says why."""

    page_id: str
    page_name: str
    png: bytes = b""
    reason: str = ""


class ExportRefused(RuntimeError):
    """The service refused or failed an export; the message is the reason to report."""


def _error_reason(action: str, response: Response) -> str:
    """A short reason from a non-success response: status, error code, and what it needs."""
    code = ""
    try:
        body = response.json()
    except ValueError:
        body = None
    error = body.get("error") if isinstance(body, dict) else None
    if isinstance(error, dict):
        code = str(error.get("code") or "")
    status = response.status_code
    reason = f"{action}: HTTP {status}" + (f" ({code[:_REASON_CHARS]})" if code else "")
    if status in (401, 403):
        reason += (
            "; the identity needs access to the report and the tenant setting for "
            "exporting reports as image files"
        )
    elif status == 404:
        reason += "; report or page not found, or Export To File is not available"
    return reason


def _retry_after(response: Response) -> float:
    """The gap the service asks for between status calls; the default when it names none."""
    try:
        asked = float(response.headers.get("Retry-After") or 0)
    except (TypeError, ValueError):
        asked = 0.0
    return min(asked, _MAX_POLL_INTERVAL_S) if asked > 0 else _MAX_POLL_INTERVAL_S


def _reports_url(workspace_id: str, report_id: str) -> str:
    group = path_id(workspace_id, "workspace_id")
    return f"{POWERBI_API}/groups/{group}/reports/{path_id(report_id, 'report_id')}"


def _png(content: bytes) -> bytes:
    """The PNG in an export file (a zip of pages yields its first image)."""
    if content.startswith(_PNG_MAGIC):
        return content
    if content.startswith(_ZIP_MAGIC):
        try:
            with zipfile.ZipFile(io.BytesIO(content)) as archive:
                for name in sorted(archive.namelist()):
                    data = archive.read(name)
                    if data.startswith(_PNG_MAGIC):
                        return data
        except zipfile.BadZipFile:
            pass
    raise ExportRefused("export file is not a PNG image")


def _order(row: Mapping[str, object]) -> int:
    order = row.get("order")
    return order if isinstance(order, int) else 0


async def list_pages(
    client: Client, token: str, workspace_id: str, report_id: str
) -> list[tuple[str, str]]:
    """``(page id, display name)`` of a report, in report order.

    Raises :class:`ExportRefused` when the listing is refused.
    """
    url = _reports_url(workspace_id, report_id) + "/pages"
    headers = {"Authorization": f"Bearer {token}"}
    response = await send_with_throttle_retry_async(
        lambda: client.get(url, headers=headers), "Report pages"
    )
    if response.status_code != 200:
        raise ExportRefused(_error_reason("Report pages", response))
    body = response.json()
    rows = body.get("value") if isinstance(body, dict) else None
    pages = (
        [row for row in rows if isinstance(row, dict)] if isinstance(rows, list) else []
    )
    pages.sort(key=_order)
    return [
        (str(row.get("name")), str(row.get("displayName") or row.get("name")))
        for row in pages
        if row.get("name")
    ]


async def export_page(
    client: Client,
    token: str,
    workspace_id: str,
    report_id: str,
    page_id: str,
    *,
    sleep: Sleep = asyncio.sleep,
) -> bytes:
    """One report page as PNG bytes. Raises :class:`ExportRefused` with the reason."""
    base = _reports_url(workspace_id, report_id)
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    payload = {
        "format": "PNG",
        "powerBIReportConfiguration": {"pages": [{"pageName": page_id}]},
    }
    started = await send_with_throttle_retry_async(
        lambda: client.post(base + "/ExportTo", headers=headers, json=payload),
        "Export To File",
    )
    if started.status_code not in (200, 202):
        raise ExportRefused(_error_reason("Export To File", started))
    job = started.json()
    export_id = str(job.get("id") or "") if isinstance(job, dict) else ""
    if not export_id:
        raise ExportRefused("Export To File: the service returned no export id")
    # The export id is opaque text from the service: one path segment, quoted.
    status_url = f"{base}/exports/{quote(export_id, safe='')}"
    waited, interval = 0.0, _POLL_INTERVAL_S
    while waited < _MAX_WAIT_S:
        await sleep(interval)
        waited += interval
        poll = await send_with_throttle_retry_async(
            lambda: client.get(status_url, headers=headers), "Export status"
        )
        if poll.status_code not in (200, 202):
            raise ExportRefused(_error_reason("Export status", poll))
        state = poll.json()
        status = str(state.get("status") or "") if isinstance(state, dict) else ""
        if status == "Succeeded":
            file = await send_with_throttle_retry_async(
                lambda: client.get(status_url + "/file", headers=headers),
                "Export file",
            )
            if file.status_code != 200:
                raise ExportRefused(_error_reason("Export file", file))
            return _png(file.content)
        if status == "Failed":
            raise ExportRefused("Export To File: the export job failed")
        # Close together at first (a small page is ready in seconds), then no more
        # often than the service asks.
        interval = min(interval * _POLL_BACKOFF, _retry_after(poll))
    raise ExportRefused(f"Export To File: not finished after {int(waited)}s")


async def export_pages(
    client: Client,
    token: str,
    workspace_id: str,
    report_id: str,
    pages: list[tuple[str, str]],
    *,
    sleep: Sleep = asyncio.sleep,
) -> list[PageImage]:
    """Each page of ``pages`` (``(id, display name)``) as an image or a reason, in the
    order given.

    A few jobs run at a time (``_CONCURRENT_EXPORTS``): one job takes minutes, and the
    service limits how many a capacity runs at once.
    """
    gate = asyncio.Semaphore(_CONCURRENT_EXPORTS)

    async def one(index: int, page_id: str, name: str) -> PageImage:
        if index >= MAX_PAGES:
            reason = f"not exported: only the first {MAX_PAGES} pages are compared"
            return PageImage(page_id, name, reason=reason)
        try:
            async with gate:
                png = await export_page(
                    client, token, workspace_id, report_id, page_id, sleep=sleep
                )
            return PageImage(page_id, name, png)
        except (ExportRefused, ValueError) as error:
            logger.info("Export To File: page not exported (%s)", type(error).__name__)
            return PageImage(page_id, name, reason=str(error))
        except (httpx.HTTPError, OSError) as error:
            reason = f"Export To File: network error ({type(error).__name__})"
            return PageImage(page_id, name, reason=reason)

    return list(
        await asyncio.gather(
            *(one(index, page_id, name) for index, (page_id, name) in enumerate(pages))
        )
    )
