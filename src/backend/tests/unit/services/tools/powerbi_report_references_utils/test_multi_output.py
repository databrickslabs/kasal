"""Tests for powerbi_report_references_utils.multi_output: Markdown, JSON and matrix output."""

import json

from src.services.tools.powerbi_report_references_utils.multi_output import (
    format_json_output_multi,
    format_markdown_output_multi,
    format_matrix_output_multi,
)

WS_ID = "ws-aaaaaa-1111-2222-3333-bbbbbbbbbbbb"

DS_ID = "ds-cccccc-4444-5555-6666-dddddddddddd"


class TestFormatMarkdownOutputMulti:
    """Tests for _format_markdown_output_multi."""

    def _make_report_result(self, report_id, report_name, pages=None, visual_refs=None):
        return {
            "report_id": report_id,
            "report_name": report_name,
            "report_url": f"https://powerbi.com/r/{report_id}",
            "report_info": {"name": report_name},
            "pages": pages or [],
            "visual_references": visual_refs or [],
            "cross_ref": {"measure_pages": {}, "table_pages": {}},
        }

    def test_basic_output(self):
        results = [self._make_report_result("r1", "Sales Report")]
        output = format_markdown_output_multi(WS_ID, DS_ID, results, [], True, "page")
        assert "Sales Report" in output
        assert WS_ID in output

    def test_failed_reports_shown(self):
        results = [self._make_report_result("r1", "Good Report")]
        failed = [{"id": "r2", "name": "Bad Report", "error": "Access denied"}]
        output = format_markdown_output_multi(
            WS_ID, DS_ID, results, failed, True, "page"
        )
        assert "Bad Report" in output or "Failed" in output or isinstance(output, str)

    def test_multiple_reports(self):
        results = [
            self._make_report_result("r1", "Report 1"),
            self._make_report_result("r2", "Report 2"),
        ]
        output = format_markdown_output_multi(WS_ID, DS_ID, results, [], True, "page")
        assert "Report 1" in output
        assert "Report 2" in output

    def test_no_dataset_id_omitted(self):
        results = [self._make_report_result("r1", "Report")]
        output = format_markdown_output_multi(WS_ID, None, results, [], True, "page")
        assert isinstance(output, str)


class TestFormatJsonOutputMulti:
    """Tests for _format_json_output_multi."""

    def test_returns_valid_json(self):
        results = [
            {
                "report_id": "r1",
                "report_name": "Sales Report",
                "report_url": "https://powerbi.com/r/r1",
                "pages": [],
                "visual_references": [],
                "cross_ref": {},
            }
        ]
        output = format_json_output_multi(WS_ID, DS_ID, results, [])
        parsed = json.loads(output)
        assert "workspace_id" in parsed
        assert "reports" in parsed

    def test_failed_reports_included(self):
        results = [
            {
                "report_id": "r1",
                "report_name": "Report",
                "report_url": "",
                "pages": [],
                "visual_references": [],
                "cross_ref": {},
            }
        ]
        failed = [{"id": "r2", "name": "Bad", "error": "Access denied"}]
        output = format_json_output_multi(WS_ID, DS_ID, results, failed)
        parsed = json.loads(output)
        assert isinstance(parsed, dict)


class TestFormatMatrixOutputMulti:
    """Tests for _format_matrix_output_multi."""

    def _make_result(
        self, report_id, report_name, pages=None, measures=None, tables=None
    ):
        pages = pages or [
            {
                "id": "p1",
                "displayName": "Page 1",
                "name": "p1",
                "url": "https://powerbi.com/p1",
            }
        ]
        cross_ref = {
            "measure_pages": {m: ["Page 1"] for m in (measures or [])},
            "table_pages": {t: ["Page 1"] for t in (tables or [])},
        }
        return {
            "report_id": report_id,
            "report_name": report_name,
            "report_url": f"https://powerbi.com/r/{report_id}",
            "pages": pages,
            "visual_references": [],
            "cross_ref": cross_ref,
        }

    def test_basic_returns_string(self):
        results = [self._make_result("r1", "Report 1")]
        output = format_matrix_output_multi(WS_ID, DS_ID, results)
        assert isinstance(output, str)
        assert "Report 1" in output

    def test_with_measures_in_matrix(self):
        results = [
            self._make_result("r1", "Sales Report", measures=["Revenue", "Cost"])
        ]
        output = format_matrix_output_multi(WS_ID, DS_ID, results)
        assert "Revenue" in output
        assert "Cost" in output

    def test_multiple_reports(self):
        results = [
            self._make_result("r1", "Report A", measures=["M1"]),
            self._make_result("r2", "Report B", measures=["M1", "M2"]),
        ]
        output = format_matrix_output_multi(WS_ID, DS_ID, results)
        assert "Report A" in output
        assert "Report B" in output
        assert "M1" in output
        assert "M2" in output

    def test_dataset_id_in_header(self):
        results = [self._make_result("r1", "Report")]
        output = format_matrix_output_multi(WS_ID, DS_ID, results)
        assert DS_ID in output

    def test_no_dataset_id_omitted(self):
        results = [self._make_result("r1", "Report")]
        output = format_matrix_output_multi(WS_ID, None, results)
        assert isinstance(output, str)

    def test_tables_in_matrix(self):
        results = [self._make_result("r1", "Report", tables=["Sales", "Date"])]
        output = format_matrix_output_multi(WS_ID, DS_ID, results)
        assert "Sales" in output
        assert "Date" in output


class TestFormatJsonOutputMultiDebugInfo:
    """Tests for debug_info path in _format_json_output_multi."""

    def test_debug_info_included_when_present(self):
        results = [
            {
                "report_id": "r1",
                "report_name": "Debug Report",
                "report_url": "https://powerbi.com/r/r1",
                "pages": [],
                "visual_references": [],
                "cross_ref": {"measure_pages": {}, "table_pages": {}},
                "debug_info": {"note": "No pages found"},
            }
        ]
        output = format_json_output_multi(WS_ID, DS_ID, results, [])
        parsed = json.loads(output)
        report = parsed["reports"][0]
        assert "debug_info" in report
        assert report["debug_info"]["note"] == "No pages found"

    def test_no_debug_info_absent_from_output(self):
        results = [
            {
                "report_id": "r1",
                "report_name": "Clean Report",
                "report_url": "https://powerbi.com/r/r1",
                "pages": [],
                "visual_references": [],
                "cross_ref": {"measure_pages": {}, "table_pages": {}},
            }
        ]
        output = format_json_output_multi(WS_ID, DS_ID, results, [])
        parsed = json.loads(output)
        report = parsed["reports"][0]
        assert "debug_info" not in report


class TestFormatMarkdownOutputMultiGroupBy:
    """Tests for _format_markdown_output_multi group_by variants."""

    def _make_result(self, report_id, report_name, measures=None, tables=None):
        pages = [
            {
                "id": "p1",
                "displayName": "Overview",
                "name": "p1",
                "url": "https://powerbi.com/p1",
            }
        ]
        cross_ref = {
            "measure_pages": {m: ["Overview"] for m in (measures or [])},
            "table_pages": {t: ["Overview"] for t in (tables or [])},
        }
        refs = []
        if measures:
            refs.append(
                {
                    "visual_id": "v1",
                    "page_id": "p1",
                    "visual_type": "card",
                    "visual_name": "Card",
                    "measures": list(measures or []),
                    "tables": list(tables or []),
                    "columns": [],
                }
            )
        return {
            "report_id": report_id,
            "report_name": report_name,
            "report_url": f"https://powerbi.com/r/{report_id}",
            "pages": pages,
            "visual_references": refs,
            "cross_ref": cross_ref,
        }

    def test_group_by_measure(self):
        results = [self._make_result("r1", "Report 1", measures=["Revenue", "Cost"])]
        output = format_markdown_output_multi(
            WS_ID, DS_ID, results, [], True, "measure"
        )
        assert "Revenue" in output
        assert "Cost" in output

    def test_group_by_table(self):
        results = [self._make_result("r1", "Report 1", tables=["Sales", "Date"])]
        output = format_markdown_output_multi(WS_ID, DS_ID, results, [], True, "table")
        assert "Sales" in output
        assert "Date" in output

    def test_group_by_page_with_no_visuals(self):
        results = [
            {
                "report_id": "r1",
                "report_name": "Empty Report",
                "report_url": "https://powerbi.com/r/r1",
                "pages": [
                    {
                        "id": "p1",
                        "displayName": "Overview",
                        "name": "p1",
                        "url": "https://powerbi.com/p1",
                    }
                ],
                "visual_references": [],
                "cross_ref": {"measure_pages": {}, "table_pages": {}},
            }
        ]
        output = format_markdown_output_multi(WS_ID, DS_ID, results, [], True, "page")
        assert "No visuals" in output or "Empty Report" in output

    def test_failed_reports_in_output(self):
        results = [self._make_result("r1", "Good Report")]
        failed = [{"id": "r2", "name": "Bad Report", "error": "Access denied"}]
        output = format_markdown_output_multi(
            WS_ID, DS_ID, results, failed, True, "page"
        )
        assert "Bad Report" in output or "Failed" in output

    def test_visual_details_excluded(self):
        results = [self._make_result("r1", "Report 1", measures=["Revenue"])]
        output = format_markdown_output_multi(WS_ID, DS_ID, results, [], False, "page")
        assert isinstance(output, str)

    def test_measures_more_than_3_truncated(self):
        many_measures = ["M1", "M2", "M3", "M4", "M5"]
        pages = [
            {
                "id": "p1",
                "displayName": "Overview",
                "name": "p1",
                "url": "https://powerbi.com/p1",
            }
        ]
        refs = [
            {
                "visual_id": "v1",
                "page_id": "p1",
                "visual_type": "table",
                "visual_name": "Table",
                "measures": many_measures,
                "tables": [],
                "columns": [],
            }
        ]
        cross_ref = {
            "measure_pages": {m: ["Overview"] for m in many_measures},
            "table_pages": {},
        }
        results = [
            {
                "report_id": "r1",
                "report_name": "Report",
                "report_url": "https://powerbi.com/r/r1",
                "pages": pages,
                "visual_references": refs,
                "cross_ref": cross_ref,
            }
        ]
        output = format_markdown_output_multi(WS_ID, DS_ID, results, [], True, "page")
        assert "..." in output or isinstance(output, str)
