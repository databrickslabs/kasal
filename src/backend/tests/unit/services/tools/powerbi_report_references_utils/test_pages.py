"""Tests for powerbi_report_references_utils.pages: report info, pages, and report/page URLs."""

import base64
import json

from src.services.tools.powerbi_report_references_utils.pages import (
    build_page_url,
    build_report_url,
    parse_pages,
    parse_pages_from_report_json,
    parse_report_info,
)

WS_ID = "ws-aaaaaa-1111-2222-3333-bbbbbbbbbbbb"

REPORT_ID = "rpt-99999-1111-2222-3333-444444444444"


def _b64(obj) -> str:
    return base64.b64encode(json.dumps(obj).encode()).decode()


class TestUrlBuilders:

    def test_build_report_url(self):
        url = build_report_url(WS_ID, REPORT_ID)
        assert WS_ID in url
        assert REPORT_ID in url
        assert url.startswith("https://")

    def test_build_page_url_with_page_id(self):
        url = build_page_url(WS_ID, REPORT_ID, "PageXYZ")
        assert WS_ID in url
        assert REPORT_ID in url
        assert "PageXYZ" in url

    def test_build_page_url_empty_page_id(self):
        url = build_page_url(WS_ID, REPORT_ID, "")
        assert WS_ID in url
        assert REPORT_ID in url


class TestParseReportInfo:

    def test_empty_parts_returns_empty_dict(self):
        result = parse_report_info([])
        assert result == {}

    def test_no_report_json_part_returns_empty(self):
        part = {
            "path": "definition/pages/page1/page.json",
            "payload": _b64({"name": "p1"}),
        }
        result = parse_report_info([part])
        assert result == {}

    def test_report_json_part_parsed(self):
        report_data = {"name": "My Report", "version": "5.0"}
        part = {"path": "definition/report.json", "payload": _b64(report_data)}
        result = parse_report_info([part])
        assert result.get("name") == "My Report"

    def test_invalid_base64_returns_empty(self):
        part = {"path": "definition/report.json", "payload": "not-valid-base64!!!"}
        result = parse_report_info([part])
        assert result == {}


class TestParsePages:

    def test_empty_parts_returns_empty_list(self):
        result = parse_pages([])
        assert result == []

    def test_page_json_file_parsed(self):
        page_data = {"name": "Overview", "displayName": "Overview", "ordinal": 0}
        part = {
            "path": "definition/pages/page1/page.json",
            "payload": _b64(page_data),
        }
        result = parse_pages([part])
        assert len(result) == 1
        assert result[0]["name"] == "Overview"

    def test_pages_sorted_by_ordinal(self):
        page2 = {"name": "Page2", "displayName": "Page 2", "ordinal": 1}
        page1 = {"name": "Page1", "displayName": "Page 1", "ordinal": 0}
        parts = [
            {"path": "definition/pages/p2/page.json", "payload": _b64(page2)},
            {"path": "definition/pages/p1/page.json", "payload": _b64(page1)},
        ]
        result = parse_pages(parts)
        assert result[0]["ordinal"] == 0
        assert result[1]["ordinal"] == 1

    def test_report_json_embedded_pages(self):
        report_data = {
            "pages": [
                {"name": "p1", "displayName": "Page 1", "ordinal": 0},
                {"name": "p2", "displayName": "Page 2", "ordinal": 1},
            ]
        }
        part = {"path": "report.json", "payload": _b64(report_data)}
        result = parse_pages([part])
        assert len(result) == 2

    def test_report_json_sections_key(self):
        report_data = {
            "sections": [{"name": "s1", "displayName": "Section 1", "ordinal": 0}]
        }
        part = {"path": "report.json", "payload": _b64(report_data)}
        result = parse_pages([part])
        assert len(result) == 1

    def test_invalid_base64_skipped_gracefully(self):
        part = {"path": "definition/pages/p1/page.json", "payload": "!!invalid!!"}
        result = parse_pages([part])
        assert isinstance(result, list)


class TestParsePagesFromReportJson:

    def test_no_pages_key_returns_empty(self):
        report_data = {"config": "something"}
        part = {"path": "report.json", "payload": _b64(report_data)}
        result = parse_pages_from_report_json([part])
        assert result == []

    def test_report_pages_key(self):
        report_data = {
            "reportPages": [{"name": "rp1", "displayName": "RP1", "ordinal": 0}]
        }
        part = {"path": "report.json", "payload": _b64(report_data)}
        result = parse_pages_from_report_json([part])
        assert len(result) == 1


class TestReportRefsParsePagesFromReportJson:
    """Tests for _parse_pages_from_report_json on the report references tool."""

    def _make_part(self, path, data):
        payload = base64.b64encode(json.dumps(data).encode()).decode()
        return {"path": path, "payload": payload}

    def test_empty_returns_empty(self):
        result = parse_pages_from_report_json([])
        assert result == []

    def test_report_pages_key(self):
        data = {"reportPages": [{"name": "rp1", "displayName": "RP1", "ordinal": 0}]}
        part = self._make_part("report.json", data)
        result = parse_pages_from_report_json([part])
        assert len(result) >= 1

    def test_sections_key(self):
        data = {"sections": [{"name": "s1", "displayName": "S1", "ordinal": 0}]}
        part = self._make_part("report.json", data)
        result = parse_pages_from_report_json([part])
        assert len(result) >= 1

    def test_no_pages_data_returns_empty(self):
        data = {"config": "no pages here"}
        part = self._make_part("report.json", data)
        result = parse_pages_from_report_json([part])
        assert result == []
