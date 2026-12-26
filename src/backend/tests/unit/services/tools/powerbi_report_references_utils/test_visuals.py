"""Tests for powerbi_report_references_utils.visuals: reading visuals from PBIR parts and report.json."""

import base64
import json

from src.services.tools.powerbi_report_references_utils.visuals import (
    parse_visuals,
    parse_visuals_from_report_json,
)


def _b64(obj) -> str:
    return base64.b64encode(json.dumps(obj).encode()).decode()


class TestParseVisuals:

    def test_empty_parts_returns_empty_list(self):
        result = parse_visuals([])
        assert result == []

    def test_visual_json_file_parsed(self):
        visual_data = {
            "name": "visual1",
            "visual": {"visualType": "card"},
        }
        part = {
            "path": "definition/pages/page1/visuals/vis1/visual.json",
            "payload": _b64(visual_data),
        }
        result = parse_visuals([part])
        assert len(result) == 1
        assert result[0]["type"] == "card"

    def test_visual_without_type_uses_unknown(self):
        visual_data = {"name": "vis_no_type"}
        part = {
            "path": "definition/pages/p1/visuals/v1/visual.json",
            "payload": _b64(visual_data),
        }
        result = parse_visuals([part])
        assert len(result) == 1
        assert result[0]["type"] == "unknown"

    def test_visual_page_id_extracted(self):
        visual_data = {"visual": {"visualType": "barChart"}}
        part = {
            "path": "definition/pages/MyPage/visuals/MyVis/visual.json",
            "payload": _b64(visual_data),
        }
        result = parse_visuals([part])
        assert result[0]["page_id"] == "MyPage"


class TestParseVisualsFromReportJson:
    """Tests for _parse_visuals_from_report_json."""

    def _make_part(self, path, data):
        payload = base64.b64encode(json.dumps(data).encode()).decode()
        return {"path": path, "payload": payload}

    def test_empty_parts_returns_empty(self):
        result = parse_visuals_from_report_json([])
        assert result == []

    def test_pages_with_visual_containers(self):
        data = {
            "pages": [
                {
                    "name": "p1",
                    "visualContainers": [
                        {
                            "name": "vis1",
                            "visualType": "card",
                            "config": json.dumps(
                                {"singleVisual": {"visualType": "card"}}
                            ),
                        }
                    ],
                }
            ]
        }
        part = self._make_part("report.json", data)
        result = parse_visuals_from_report_json([part])
        assert len(result) == 1
        assert result[0]["id"] == "vis1"

    def test_pages_with_visuals_key(self):
        data = {
            "pages": [
                {
                    "name": "p1",
                    "visuals": [{"name": "v1", "visual": {"visualType": "barChart"}}],
                }
            ]
        }
        part = self._make_part("report.json", data)
        result = parse_visuals_from_report_json([part])
        assert len(result) == 1
        # The "visual" key is parsed - type is extracted from visual.visualType
        assert result[0]["type"] == "barChart"

    def test_sections_key_supported(self):
        data = {
            "sections": [
                {
                    "name": "sec1",
                    "visualContainers": [{"name": "vis2", "visualType": "lineChart"}],
                }
            ]
        }
        part = self._make_part("report.json", data)
        result = parse_visuals_from_report_json([part])
        assert len(result) == 1

    def test_config_as_dict(self):
        data = {
            "pages": [
                {
                    "name": "p1",
                    "visualContainers": [
                        {
                            "name": "vis3",
                            "config": {"singleVisual": {"visualType": "table"}},
                        }
                    ],
                }
            ]
        }
        part = self._make_part("report.json", data)
        result = parse_visuals_from_report_json([part])
        assert len(result) == 1
        assert result[0]["type"] == "table"

    def test_report_pages_key_supported(self):
        data = {
            "reportPages": [
                {
                    "name": "rp1",
                    "visualContainers": [{"name": "v1", "visualType": "card"}],
                }
            ]
        }
        part = self._make_part("report.json", data)
        result = parse_visuals_from_report_json([part])
        assert len(result) == 1

    def test_visual_with_visual_key(self):
        data = {
            "pages": [
                {
                    "name": "p1",
                    "visualContainers": [
                        {
                            "name": "v1",
                            "visual": {"visualType": "pieChart"},
                        }
                    ],
                }
            ]
        }
        part = self._make_part("report.json", data)
        result = parse_visuals_from_report_json([part])
        assert len(result) == 1
        assert result[0]["type"] == "pieChart"

    def test_no_pages_in_report_json(self):
        data = {"config": "nothing"}
        part = self._make_part("report.json", data)
        result = parse_visuals_from_report_json([part])
        assert result == []

    def test_invalid_base64_skipped(self):
        part = {"path": "report.json", "payload": "!!invalid!!"}
        result = parse_visuals_from_report_json([part])
        assert isinstance(result, list)
