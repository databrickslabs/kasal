"""A filtered job listing finds partial matches past the first page."""

import asyncio

from src.services.tools.databricks_jobs_utils import collect_jobs, job_matches


def _job(job_id, name, creator="a@example.com"):
    return {"job_id": job_id, "settings": {"name": name}, "creator_user_name": creator}


class _Pages:
    """A ``jobs/list`` that serves fixed pages and records each call's params."""

    def __init__(self, pages):
        self.pages = pages
        self.params = []

    async def __call__(self, method, endpoint, params=None):
        assert (method, endpoint) == ("GET", "/api/2.2/jobs/list")
        self.params.append(dict(params))
        index = len(self.params) - 1
        more = index + 1 < len(self.pages)
        page = {"jobs": self.pages[index], "has_more": more}
        if more:
            page["next_page_token"] = f"t{index + 1}"
        return page


def test_job_matches_is_a_case_insensitive_substring_of_name_or_id():
    job = _job(179416684771266, "[1794] Trace Metrics Computation Job")
    assert job_matches(job, "trace metrics")
    assert job_matches(job, "7941668")
    assert not job_matches(job, "dashboard")


def test_the_name_filter_is_applied_here_never_sent_as_the_exact_name_param():
    api = _Pages(
        [
            [_job(1, "Daily load"), _job(2, "Other")],
            [_job(3, "[x] Trace Metrics Computation Job")],
        ]
    )
    listing = asyncio.run(collect_jobs(api, limit=20, name_filter="Trace Metrics"))

    assert [job["job_id"] for job in listing.jobs] == [3]
    assert listing.complete is True
    assert all("name" not in params for params in api.params)
    assert api.params[0]["limit"] == 100
    assert api.params[0]["expand_tasks"] is True
    assert api.params[1]["page_token"] == "t1"


def test_the_creator_filter_reads_past_the_first_limit_jobs():
    api = _Pages(
        [
            [_job(i, f"J{i}", "other@example.com") for i in range(3)],
            [_job(9, "Mine", "me@example.com")],
        ]
    )
    listing = asyncio.run(collect_jobs(api, limit=2, creator="me@example.com"))
    assert [job["job_id"] for job in listing.jobs] == [9]
    assert len(api.params) == 2


def test_an_unfiltered_listing_stops_at_limit_with_a_page_of_that_size():
    api = _Pages([[_job(1, "A"), _job(2, "B"), _job(3, "C")], [_job(4, "D")]])
    listing = asyncio.run(collect_jobs(api, limit=3))
    assert [job["job_id"] for job in listing.jobs] == [1, 2, 3]
    assert api.params[0]["limit"] == 3
    assert len(api.params) == 1


def test_a_filtered_listing_stops_at_max_pages_and_says_it_is_partial():
    api = _Pages([[_job(i, "nope")] for i in range(5)])
    listing = asyncio.run(collect_jobs(api, limit=10, name_filter="match", max_pages=3))
    assert listing.jobs == []
    assert (listing.scanned, listing.complete) == (3, False)
    assert len(api.params) == 3
