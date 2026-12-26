"""What the first run against the real services showed (2026-12-09): an export job takes
minutes, a report that does not render is exported as a blank page, and the report
references of a PBIR report listed ``pages.json`` as a page and every measure as a column.
"""

import base64
import json
import struct
import zlib
from pathlib import Path

from src.services.tools.dashboard_creator_utils import (
    page_compare,
    page_export,
    screenshots,
)
from src.services.tools.dashboard_creator_utils.png_check import is_blank_png
from src.services.tools.powerbi_report_references_utils.pages import parse_pages
from src.services.tools.powerbi_report_references_utils.references import (
    extract_visual_references,
)
from src.services.tools.powerbi_report_references_utils.visuals import parse_visuals

from .test_screenshot_comparison import PNG, FakePowerBI, FakeResponse, _run

REPORT_FOLDER = (
    Path(__file__).parents[4] / "benchmark" / "models" / "example_sales" / "report"
)


def _png(rows: list[bytes], width: int, colour_type: int = 2, interlace: int = 0):
    """A PNG from already filtered scanlines (filter byte first)."""

    def chunk(kind: bytes, body: bytes) -> bytes:
        return struct.pack(">I", len(body)) + kind + body + b"\x00\x00\x00\x00"

    header = struct.pack(">IIBBBBB", width, len(rows), 8, colour_type, 0, 0, interlace)
    data = zlib.compress(b"".join(rows))
    return (
        b"\x89PNG\r\n\x1a\n"
        + chunk(b"IHDR", header)
        + chunk(b"IDAT", data[:7])
        + chunk(b"IDAT", data[7:])
        + chunk(b"IEND", b"")
    )


WHITE = b"\xff\xff\xff"
BLANK = _png(
    [b"\x00" + WHITE * 4, b"\x02" + b"\x00" * 12, b"\x01" + WHITE + b"\x00" * 9], 4
)
DRAWN = _png([b"\x00" + WHITE * 4, b"\x00" + WHITE * 2 + b"\x10\x20\x30" + WHITE], 4)


# ── a blank image ────────────────────────────────────────────────────────────


def test_a_single_colour_image_is_blank_whatever_the_row_filter():
    assert is_blank_png(BLANK)
    assert is_blank_png(_png([b"\x00" + b"\x07" * 5] * 3, 5, colour_type=0))


def test_an_image_with_content_or_one_that_cannot_be_judged_is_not_blank():
    assert not is_blank_png(DRAWN)
    assert not is_blank_png(PNG)  # no header: not judged
    assert not is_blank_png(b"<html>")
    assert not is_blank_png(_png([b"\x00" + WHITE * 4], 4, interlace=1))
    assert not is_blank_png(_png([b"\x00" + WHITE * 3], 4))  # rows shorter than stated
    many_rows = [b"\x00" + bytes([shade]) * 3 for shade in range(20)]
    assert not is_blank_png(_png(many_rows, 3, colour_type=0))  # a vertical gradient


async def test_a_blank_power_bi_export_is_reported_not_compared():
    entries = await _run(FakePowerBI(file=BLANK), lakeview={"Sales": DRAWN})
    sales = next(e for e in entries if e["page"] == "Sales")

    assert sales["status"] == "not_compared"
    assert sales["reason"] == screenshots.BLANK_POWERBI_IMAGE
    assert sales["powerbi_image"] is False and sales["lakeview_image"] is True


async def test_a_blank_lakeview_image_is_reported_not_compared():
    entries = await _run(FakePowerBI(file=DRAWN), lakeview={"Sales": BLANK})
    sales = next(e for e in entries if e["page"] == "Sales")

    assert sales["status"] == "not_compared"
    assert sales["reason"] == screenshots.BLANK_LAKEVIEW_IMAGE


async def test_two_drawn_images_are_compared():
    entries = await _run(FakePowerBI(file=DRAWN), lakeview={"Sales": DRAWN})
    assert next(e for e in entries if e["page"] == "Sales")["status"] == "compared"


# ── the kinds the first real comparison showed were missing ──────────────────


def test_a_series_split_and_a_number_format_are_kinds_of_their_own():
    reply = json.dumps(
        {
            "summary": "s",
            "differences": [
                {"kind": "different_series", "visual": "Line", "detail": "by year"},
                {"kind": "number_format", "visual": "Card", "detail": "426.85M"},
                {"kind": "made_up", "visual": "x", "detail": "y"},
            ],
        }
    )
    _, differences = page_compare.parse_reply(reply)
    assert [d["kind"] for d in differences] == [
        "different_series",
        "number_format",
        "other",
    ]


async def test_the_model_is_told_what_is_not_a_wrong_value_or_chart_type():
    seen = []

    async def model(messages, _name):
        seen.extend(messages)
        return '{"summary": "", "differences": []}'

    await page_compare.compare_page("Overview", DRAWN, DRAWN, "m", model)
    text = seen[1]["content"][0]["text"]

    for kind in page_compare.DIFFERENCE_KINDS:
        assert kind in text
    assert "that is not a wrong value" in text
    assert "a line chart and a line chart are the same kind" in text
    assert "a slicer or filter is a visual too" in text


# ── a slow export job ────────────────────────────────────────────────────────


class Waits:
    def __init__(self):
        self.seconds = []

    async def __call__(self, seconds):
        self.seconds.append(seconds)


class SlowPowerBI(FakePowerBI):
    """Status answers carry the gap the service asks for, as the real one does."""

    async def get(self, url, *, headers):
        response = await super().get(url, headers=headers)
        if "/exports/" in url and not url.endswith("/file"):
            response.headers = {"Retry-After": "30"}
        return response


async def _export(client, pages, waits):
    return await page_export.export_pages(
        client, "token", "11111111-1111-1111-1111-111111111111",
        "22222222-2222-2222-2222-222222222222", pages, sleep=waits,
    )  # fmt: skip


async def test_a_job_of_nine_minutes_is_waited_for():
    waits = Waits()
    # 3 + 4.5 + 6.75 + ... settles at 30s: 24 status calls are about ten minutes.
    [image] = await _export(SlowPowerBI(polls_before_done=24), [("p1", "Sales")], waits)

    assert image.png == PNG and image.reason == ""
    assert waits.seconds[0] == 3.0  # a small page is asked for soon
    assert max(waits.seconds) == 30.0  # never more often than the service asks
    assert 540 <= sum(waits.seconds) <= page_export._MAX_WAIT_S


async def test_a_job_that_never_finishes_ends_with_the_time_waited():
    waits = Waits()
    [image] = await _export(
        SlowPowerBI(polls_before_done=10**6), [("p1", "Sales")], waits
    )

    assert image.png == b""
    assert image.reason.startswith("Export To File: not finished after ")
    assert page_export._MAX_WAIT_S <= sum(waits.seconds) < page_export._MAX_WAIT_S + 30


async def test_without_a_retry_after_the_gap_still_has_a_ceiling():
    waits = Waits()
    await _export(FakePowerBI(polls_before_done=12), [("p1", "Sales")], waits)
    assert max(waits.seconds) == page_export._MAX_POLL_INTERVAL_S
    assert (
        page_export._retry_after(FakeResponse(headers={"Retry-After": "soon"})) == 30.0
    )
    assert page_export._retry_after(FakeResponse(headers={"Retry-After": "5"})) == 5.0


async def test_several_pages_are_one_job_waited_for_a_little_longer():
    waits = Waits()
    pages = [(f"p{i}", f"Page {i}") for i in range(4)]
    client = SlowPowerBI(polls_before_done=10**6)
    images = await _export(client, pages, waits)

    assert len(client.jobs) == 1
    limit = page_export._MAX_WAIT_S + 3 * page_export._WAIT_PER_PAGE_S
    assert limit <= sum(waits.seconds) < limit + 30
    assert {i.reason.split(" after ")[0] for i in images} == {
        "Export To File: not finished"
    }


async def test_pages_asked_for_again_run_a_few_at_a_time_in_page_order():
    running, most = 0, 0

    class Counting(FakePowerBI):
        async def post(self, url, *, headers, json):
            nonlocal running, most
            running += 1
            most = max(most, running)
            return await super().post(url, headers=headers, json=json)

        async def get(self, url, *, headers):
            nonlocal running
            if url.endswith("/file"):
                running -= 1
            return await super().get(url, headers=headers)

    pages = [(f"p{i}", f"Page {i}") for i in range(8)]

    async def yielding(_seconds):
        import asyncio

        await asyncio.sleep(0)

    client = Counting(polls_before_done=3, left_out={p for p, _ in pages})
    images = await _export(client, pages, yielding)

    assert [i.page_name for i in images] == [name for _, name in pages]
    assert all(i.png == PNG for i in images)
    assert len(client.jobs) == 9  # the job for all pages, then one per page
    assert most == page_export._CONCURRENT_EXPORTS


# ── report references of a PBIR report (tool 78) ─────────────────────────────


def _parts():
    return [
        {
            "path": path.relative_to(REPORT_FOLDER).as_posix(),
            "payload": base64.b64encode(path.read_bytes()).decode(),
        }
        for path in sorted(REPORT_FOLDER.rglob("*.json"))
    ]


def test_pages_json_is_not_a_page_and_gives_the_report_order():
    pages = parse_pages(_parts())

    assert [page["displayName"] for page in pages] == [
        "Overview",
        "By nation",
        "Customer detail",
    ]


def test_a_measure_of_a_pbir_visual_is_a_measure_not_a_column():
    references = {
        reference["visual_id"]: reference
        for reference in extract_visual_references(parse_visuals(_parts()))
    }

    bar = references["segment_bar"]
    assert bar["measures"] == ["Net Revenue"]
    assert bar["columns"] == ["market_segment"]
    assert bar["title"] == "Net Revenue by market_segment"
    table = references["nation_table"]
    assert table["measures"] == ["Gross Revenue", "Net Revenue", "Order Count"]
    assert table["columns"] == ["nation"]
    assert references["year_slicer"]["measures"] == []
    assert references["year_slicer"]["columns"] == ["year"]
