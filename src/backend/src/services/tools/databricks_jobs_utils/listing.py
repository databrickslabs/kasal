"""Listing jobs with a substring filter and an optional creator, page by page.

The Jobs API's ``name`` parameter is an EXACT (case-insensitive) match, so it
cannot serve a substring filter: sending it made "Trace Metrics" find nothing
while "[1794...] Trace Metrics Computation Job" found the job. Filtering is done
here instead, over the pages the API returns, until ``limit`` jobs match or
``max_pages`` pages have been read. Filtering only the first ``limit`` jobs
(what ``list_my_jobs`` did) misses every match past them.
"""

from __future__ import annotations

import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from src.services.tools.databricks_jobs_utils.job_formatting import format_job_list
from src.services.tools.databricks_jobs_utils.log import logger

#: ``(method, endpoint, params=...)`` -> the decoded JSON body.
JobsApiCall = Callable[..., Awaitable[dict[str, object]]]

JOBS_LIST_ENDPOINT = "/api/2.2/jobs/list"
#: The largest page ``jobs/list`` serves.
PAGE_SIZE = 100
#: How many pages a filtered listing reads before it stops (2,000 jobs).
MAX_PAGES = 20


@dataclass(frozen=True)
class JobListing:
    jobs: list[dict[str, object]]
    scanned: int  # jobs read from the API
    complete: bool  # every job in the workspace was read, or ``limit`` matched


def job_matches(job: dict[str, object], needle: str) -> bool:
    """``needle`` is a case-insensitive substring of the job's name or its ID."""
    lowered = needle.lower()
    settings = job.get("settings")
    name = str(settings.get("name") or "") if isinstance(settings, dict) else ""
    name = name.lower()
    return lowered in name or lowered in str(job.get("job_id", ""))


def _keep(job: dict[str, object], name_filter: str | None, creator: str | None) -> bool:
    if creator and job.get("creator_user_name", "") != creator:
        return False
    return not name_filter or job_matches(job, name_filter)


async def collect_jobs(
    call: JobsApiCall,
    *,
    limit: int,
    name_filter: str | None = None,
    creator: str | None = None,
    max_pages: int = MAX_PAGES,
) -> JobListing:
    """Up to ``limit`` jobs that pass the filters, reading at most ``max_pages``."""
    filtering = bool(name_filter or creator)
    page_size = PAGE_SIZE if filtering else max(1, min(limit, PAGE_SIZE))
    kept: list[dict[str, object]] = []
    scanned = 0
    page_token: str | None = None
    for _ in range(max_pages):
        params: dict[str, object] = {"limit": page_size, "expand_tasks": True}
        if page_token:
            params["page_token"] = page_token
        response = await call("GET", JOBS_LIST_ENDPOINT, params=params)
        page = response.get("jobs")
        jobs = (
            [job for job in page if isinstance(job, dict)]
            if isinstance(page, list)
            else []
        )
        scanned += len(jobs)
        kept.extend(job for job in jobs if _keep(job, name_filter, creator))
        if len(kept) >= limit:
            return JobListing(kept[:limit], scanned, True)
        next_token = response.get("next_page_token")
        if not response.get("has_more", False) or not next_token:
            return JobListing(kept, scanned, True)
        page_token = str(next_token)
    return JobListing(kept, scanned, False)


def partial_scan_note(listing: JobListing) -> str:
    """A note that the listing stopped early, so the caller narrows its filter."""
    if listing.complete:
        return ""
    return (
        f"\nNote: searched the first {listing.scanned} jobs of the workspace; "
        "more exist. Narrow name_filter to find others.\n"
    )


def listing_report(
    tag: str,
    listing: JobListing,
    start_time: float,
    header: str,
    *,
    include_creator: bool,
) -> str:
    """A listing as the agent reads it: the header, the jobs, how long it took."""
    output = f"{header}:\n" + "=" * 80 + "\n"
    output += format_job_list(listing.jobs, include_creator=include_creator)
    output += partial_scan_note(listing)
    execution_time = time.time() - start_time
    logger.info("[%s] Completed in %.3fs", tag, execution_time)
    return output + f"\n⏱️ Listed {len(listing.jobs)} jobs in {execution_time:.2f}s"
