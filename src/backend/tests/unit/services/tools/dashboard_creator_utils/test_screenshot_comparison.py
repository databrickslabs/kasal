"""Screenshot comparison: the Power BI Export To File calls and the vision-model comparison,
with fakes for both (no network, no model)."""

import base64
import io
import json
import zipfile
from unittest.mock import AsyncMock, patch

import httpx

from src.services.tools.dashboard_creator_utils import page_compare, screenshots
from src.services.tools.dashboard_creator_utils.page_compare import (
    compare_page,
    decode_images,
    parse_reply,
)
from src.services.tools.dashboard_creator_utils.page_export import (
    MAX_PAGES,
    export_pages,
    list_pages,
)

PNG = b"\x89PNG\r\n\x1a\n" + b"power-bi-page"
OTHER_PNG = b"\x89PNG\r\n\x1a\n" + b"lakeview-page"
WORKSPACE = "11111111-1111-1111-1111-111111111111"
REPORT = "22222222-2222-2222-2222-222222222222"
BASE = f"https://api.powerbi.com/v1.0/myorg/groups/{WORKSPACE}/reports/{REPORT}"


class FakeResponse:
    def __init__(self, status_code=200, body=None, content=b"", headers=None):
        self.status_code = status_code
        self._body = body
        self.content = content
        self.headers = headers or {}
        self.text = json.dumps(body) if body is not None else ""

    def json(self):
        if self._body is None:
            raise ValueError("no JSON")
        return self._body


class FakePowerBI:
    """Export To File as the public REST API describes it: start, poll, download."""

    def __init__(
        self, *, refuse=None, fail=(), file=PNG, polls_before_done=1, left_out=()
    ):
        self.refuse = refuse  # a FakeResponse for every ExportTo call
        self.fail = set(fail)  # page ids whose job ends "Failed"
        self.file = file
        self.polls_before_done = polls_before_done
        self.left_out = set(left_out)  # page ids a job for several pages leaves out
        self.jobs = {}
        self.polled = {}
        self.calls = []

    async def post(self, url, *, headers, json):
        self.calls.append(("POST", url))
        assert headers["Authorization"] == "Bearer token"
        assert url == f"{BASE}/ExportTo" and json["format"] == "PNG"
        if self.refuse is not None:
            return self.refuse
        names = [
            page["pageName"] for page in json["powerBIReportConfiguration"]["pages"]
        ]
        export_id = f"job={len(self.jobs)}"
        # One page: its id. Several: the tuple of ids (the file is then a zip).
        self.jobs[export_id] = names[0] if len(names) == 1 else tuple(names)
        return FakeResponse(202, {"id": export_id, "status": "NotStarted"})

    async def get(self, url, *, headers):
        self.calls.append(("GET", url))
        if url == f"{BASE}/pages":
            pages = [
                {"name": "p2", "displayName": "Detail", "order": 1},
                {"name": "p1", "displayName": "Sales", "order": 0},
            ]
            return FakeResponse(200, {"value": pages})
        tail = url.removeprefix(f"{BASE}/exports/")
        if tail.endswith("/file"):
            job = self.jobs[tail.removesuffix("/file").replace("%3D", "=")]
            return FakeResponse(200, content=self._file(job))
        export_id = tail.replace("%3D", "=")
        self.polled[export_id] = self.polled.get(export_id, 0) + 1
        job = self.jobs[export_id]
        if self.fail & set(job if isinstance(job, tuple) else [job]):
            return FakeResponse(200, {"status": "Failed"})
        done = self.polled[export_id] >= self.polls_before_done
        return FakeResponse(200, {"status": "Succeeded" if done else "Running"})

    def _file(self, job):
        """One page: the file as given. Several: a zip with ``<page id>.png`` each, as
        the service returned it on 2026-12-09."""
        if not isinstance(job, tuple):
            return self.file
        archive = io.BytesIO()
        with zipfile.ZipFile(archive, "w") as z:
            for page_id in job:
                if page_id not in self.left_out:
                    z.writestr(f"{page_id}.png", self.file)
        return archive.getvalue()


async def _no_sleep(_seconds):
    return None


async def _export(client, pages):
    return await export_pages(
        client, "token", WORKSPACE, REPORT, pages, sleep=_no_sleep
    )


async def test_pages_are_listed_in_report_order():
    assert await list_pages(FakePowerBI(), "token", WORKSPACE, REPORT) == [
        ("p1", "Sales"),
        ("p2", "Detail"),
    ]


async def test_each_page_is_exported_as_a_png_after_polling():
    client = FakePowerBI(polls_before_done=3)
    images = await _export(client, [("p1", "Sales"), ("p2", "Detail")])

    assert [(i.page_name, i.png, i.reason) for i in images] == [
        ("Sales", PNG, ""),
        ("Detail", PNG, ""),
    ]
    assert client.jobs == {"job=0": ("p1", "p2")}  # one job for all pages
    assert client.polled == {"job=0": 3}
    assert f"{BASE}/exports/job%3D0/file" in [url for _, url in client.calls]


async def test_a_page_the_zip_leaves_out_gets_a_job_of_its_own():
    client = FakePowerBI(left_out={"p2"})
    images = await _export(client, [("p1", "Sales"), ("p2", "Detail")])

    assert [(i.page_name, i.png) for i in images] == [("Sales", PNG), ("Detail", PNG)]
    assert client.jobs == {"job=0": ("p1", "p2"), "job=1": "p2"}


async def test_a_failed_job_for_all_pages_is_the_reason_of_each_page():
    client = FakePowerBI(fail={"p2"})
    images = await _export(client, [("p1", "Sales"), ("p2", "Detail")])

    assert [i.reason for i in images] == ["Export To File: the export job failed"] * 2
    assert len(client.jobs) == 1  # not asked again page by page


async def test_a_file_for_several_pages_that_is_no_zip_is_a_reason():
    client = FakePowerBI()
    client._file = lambda job: b"<html>"
    images = await _export(client, [("p1", "Sales"), ("p2", "Detail")])
    assert {i.reason for i in images} == {"export file is not a zip of PNG images"}


async def test_a_zip_of_pages_yields_its_first_png():
    archive = io.BytesIO()
    with zipfile.ZipFile(archive, "w") as z:
        z.writestr("page1.png", PNG)
    [image] = await _export(FakePowerBI(file=archive.getvalue()), [("p1", "Sales")])
    assert image.png == PNG


async def test_a_refused_export_is_a_reason_not_an_error():
    refused = FakeResponse(403, {"error": {"code": "InsufficientPrivileges"}})
    [image] = await _export(FakePowerBI(refuse=refused), [("p1", "Sales")])

    assert image.png == b""
    assert "HTTP 403" in image.reason and "InsufficientPrivileges" in image.reason
    assert "tenant setting" in image.reason


async def test_a_failed_job_and_a_non_image_file_are_reasons():
    images = await _export(FakePowerBI(fail={"p1"}), [("p1", "Sales")])
    assert images[0].reason == "Export To File: the export job failed"
    [image] = await _export(FakePowerBI(file=b"<html>"), [("p1", "Sales")])
    assert image.reason == "export file is not a PNG image"


async def test_a_network_error_is_a_reason():
    client = FakePowerBI()
    client.post = AsyncMock(side_effect=httpx.ConnectError("boom"))
    [image] = await _export(client, [("p1", "Sales")])
    assert image.reason == "Export To File: network error (ConnectError)"


async def test_pages_beyond_the_cap_are_reported_not_exported():
    pages = [(f"p{i}", f"Page {i}") for i in range(MAX_PAGES + 1)]
    images = await _export(FakePowerBI(), pages)
    assert all(i.png for i in images[:MAX_PAGES])
    assert images[-1].png == b"" and "first" in images[-1].reason


# ── the model side ──────────────────────────────────────────────────────────


def test_supplied_images_are_decoded_and_non_images_dropped():
    plain = base64.b64encode(OTHER_PNG).decode()
    raw = json.dumps(
        {
            "Sales": plain,
            "Detail": f"data:image/png;base64,{plain}",
            "Bad": base64.b64encode(b"not a png").decode(),
            "Worse": "%%%",
            "Number": 3,
        }
    )
    assert decode_images(raw) == {"Sales": OTHER_PNG, "Detail": OTHER_PNG}
    assert decode_images("not json") == {} and decode_images(None) == {}


def test_reply_parsing_keeps_known_kinds_and_tolerates_prose():
    reply = (
        "Here you go:\n```json\n"
        + json.dumps(
            {
                "summary": "One visual is missing.",
                "differences": [
                    {"kind": "missing_visual", "visual": "Map", "detail": "absent"},
                    {"kind": "colour", "visual": "Bars", "detail": "blue"},
                    "noise",
                ],
            }
        )
        + "\n```"
    )
    summary, differences = parse_reply(reply)
    assert summary == "One visual is missing."
    assert [d["kind"] for d in differences] == ["missing_visual", "other"]
    assert parse_reply("no json here") is None


async def test_both_images_reach_the_model_as_image_blocks():
    seen = {}

    async def model(messages, name):
        seen["messages"], seen["model"] = messages, name
        return json.dumps(
            {
                "summary": "Chart type differs.",
                "differences": [
                    {"kind": "wrong_chart_type", "visual": "Revenue", "detail": "pie"}
                ],
            }
        )

    result = await compare_page("Sales", PNG, OTHER_PNG, "vision-model", model)

    blocks = seen["messages"][1]["content"]
    urls = [b["image_url"]["url"] for b in blocks if b["type"] == "image_url"]
    assert urls == [
        "data:image/png;base64," + base64.b64encode(PNG).decode(),
        "data:image/png;base64," + base64.b64encode(OTHER_PNG).decode(),
    ]
    assert seen["model"] == "vision-model"
    assert result["status"] == "compared" and result["page"] == "Sales"
    assert result["differences"][0]["kind"] == "wrong_chart_type"


async def test_a_model_error_an_unreadable_reply_and_a_large_image_are_reasons():
    async def broken(_messages, _model):
        raise RuntimeError("endpoint down")

    async def chatty(_messages, _model):
        return "They look alike to me."

    failed = await compare_page("Sales", PNG, OTHER_PNG, "m", broken)
    assert failed["status"] == "not_compared"
    assert failed["reason"] == "model call failed (RuntimeError)"
    unreadable = await compare_page("Sales", PNG, OTHER_PNG, "m", chatty)
    assert unreadable["reason"] == "the model reply was not a JSON object"
    huge = PNG + b"0" * page_compare.MAX_IMAGE_BYTES
    large = await compare_page("Sales", huge, OTHER_PNG, "m", chatty)
    assert "larger than" in large["reason"]


async def test_the_default_model_call_goes_through_the_llm_manager():
    reply = {"content": '{"summary": "", "differences": []}', "usage": {}}
    with patch(
        "src.services.llm.manager.LLMManager.completion_with_usage",
        new=AsyncMock(return_value=reply),
    ) as completion:
        result = await compare_page("Sales", PNG, OTHER_PNG, "vision-model")

    assert result["status"] == "compared" and result["differences"] == []
    sent = completion.await_args.kwargs
    assert sent["model"] == "vision-model"
    assert sent["messages"][1]["content"][2]["type"] == "image_url"


# ── the whole comparison ────────────────────────────────────────────────────


async def _run(client, *, lakeview=None, dashboard=("Sales", "Detail"), pages=(), **kw):
    async def model(_messages, _name):
        return json.dumps(
            {
                "summary": "s",
                "differences": [{"kind": "layout", "visual": "v", "detail": "d"}],
            }
        )

    with patch.object(screenshots, "_token", new=AsyncMock(return_value="token")):
        return await screenshots.compare_report_pages(
            powerbi_config={},
            workspace_id=kw.get("workspace_id", WORKSPACE),
            report_id=REPORT,
            report_pages=list(pages),
            dashboard_pages=list(dashboard),
            lakeview_images=lakeview or {},
            model="vision-model",
            client=client,
            complete=model,
            sleep=_no_sleep,
        )


async def test_pages_with_both_images_are_compared_the_rest_say_why():
    entries = await _run(FakePowerBI(), lakeview={"sales ": OTHER_PNG})
    by_page = {e["page"]: e for e in entries}

    assert by_page["Sales"]["status"] == "compared"
    assert by_page["Sales"]["differences"][0]["kind"] == "layout"
    detail = by_page["Detail"]
    assert detail["status"] == "not_compared"
    assert detail["reason"] == screenshots.NO_LAKEVIEW_IMAGE
    assert detail["powerbi_image"] is True and detail["lakeview_image"] is False

    report = screenshots.comparison_report(entries)
    assert report["summary"] == {
        "pages": 2,
        "compared": 1,
        "not_compared": 1,
        "differences_by_kind": {"layout": 1},
    }


async def test_a_page_without_a_rebuilt_page_is_not_exported():
    client = FakePowerBI()
    entries = await _run(
        client, dashboard=("Sales",), pages=[("p1", "Sales"), ("p9", "Tips")]
    )

    assert client.jobs == {"job=0": "p1"}
    tips = next(e for e in entries if e["page"] == "Tips")
    assert tips["reason"] == "the page has no rebuilt dashboard page"


async def test_export_rights_missing_is_one_reasoned_entry_per_page():
    refused = FakeResponse(403, {"error": {"code": "FeatureNotAvailable"}})
    entries = await _run(FakePowerBI(refuse=refused), lakeview={"Sales": OTHER_PNG})

    assert {e["status"] for e in entries} == {"not_compared"}
    assert all("HTTP 403 (FeatureNotAvailable)" in e["reason"] for e in entries)


async def test_missing_ids_a_token_error_and_a_refused_listing_are_report_entries():
    [entry] = await _run(FakePowerBI(), workspace_id="")
    assert entry["page"] == screenshots.REPORT and "workspace_id" in entry["reason"]

    with patch.object(
        screenshots, "_token", new=AsyncMock(side_effect=Exception("bad secret"))
    ):
        [entry] = await screenshots.compare_report_pages(
            powerbi_config={},
            workspace_id=WORKSPACE,
            report_id=REPORT,
            report_pages=[],
            dashboard_pages=["Sales"],
            lakeview_images={},
            model="m",
            client=FakePowerBI(),
        )
    assert entry["reason"] == "no Power BI access token (Exception)"
    assert "bad secret" not in json.dumps(entry)

    client = FakePowerBI()
    client.get = AsyncMock(return_value=FakeResponse(401, {"error": {"code": "X"}}))
    [entry] = await _run(client)
    assert entry["page"] == screenshots.REPORT and "HTTP 401" in entry["reason"]
