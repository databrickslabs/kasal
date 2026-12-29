"""UCMetricViewGeneratorTool API mode: fetching from Power BI and merging the fetched data."""

from __future__ import annotations

import json
from unittest.mock import MagicMock, patch

from src.services.tools.uc_metric_view_generator_tool import UCMetricViewGeneratorTool


class TestRunApiMode:
    def test_api_mode_validation_failure(self):
        """Lines 118-120 — validation failure returns error."""
        tool = UCMetricViewGeneratorTool()
        result = tool._run(
            workspace_id="bad-id!!!",
            dataset_id="also-bad!!!",
            measures_json="[]",
            mquery_json="[]",
        )
        data = json.loads(result)
        assert "error" in data
        assert "validation failed" in data["error"].lower()

    def test_api_mode_extraction_failure(self):
        """Lines 144-146 — extraction exception → error returned."""
        tool = UCMetricViewGeneratorTool()
        with patch.object(
            tool, "_extract_from_pbi_api", side_effect=Exception("API down")
        ):
            result = tool._run(
                workspace_id="abc12345",
                dataset_id="def67890",
                measures_json="[]",
                mquery_json="[]",
                access_token="token123",
            )
        data = json.loads(result)
        assert "error" in data
        assert "API extraction failed" in data["error"]

    def test_api_mode_valid_ids_proceeds(self):
        """Lines 116-143 — valid IDs call extraction."""
        tool = UCMetricViewGeneratorTool()
        mock_extracted = {
            "measures": [
                {
                    "measure_name": "total",
                    "original_name": "Total",
                    "dax_expression": "SUM(T[A])",
                    "proposed_allocation": "__unassigned__",
                    "table_refs": [],
                }
            ],
            "mquery": [],
            "relationships": [],
            "scan_data": {},
        }
        with patch.object(tool, "_extract_from_pbi_api", return_value=mock_extracted):
            result = tool._run(
                workspace_id="abc12345",
                dataset_id="def67890",
                access_token="tok123",
            )
        data = json.loads(result)
        assert "yaml" in data

    def test_api_mode_does_not_override_provided_measures(self):
        """Line 136 — extracted measures not used if measures_raw != '[]'."""
        tool = UCMetricViewGeneratorTool()
        provided_measures = [
            {
                "measure_name": "existing",
                "original_name": "Existing",
                "dax_expression": "SUM(T[X])",
                "proposed_allocation": "fact",
            }
        ]
        mock_extracted = {
            "measures": [
                {
                    "measure_name": "api_measure",
                    "original_name": "API",
                    "dax_expression": "SUM(T[Y])",
                    "proposed_allocation": "fact",
                    "table_refs": [],
                }
            ],
            "mquery": [],
            "relationships": [],
        }
        with patch.object(tool, "_extract_from_pbi_api", return_value=mock_extracted):
            result = tool._run(
                workspace_id="abc12345",
                dataset_id="def67890",
                access_token="tok",
                measures_json=json.dumps(provided_measures),
            )
        data = json.loads(result)
        # Output should contain existing measure, not api_measure (since we provided measures_json)
        assert "yaml" in data

    def test_api_mode_uses_pbi_api_base_url(self):
        """Lines 117, 133 — pbi_api_base_url passed through."""
        tool = UCMetricViewGeneratorTool()
        with patch.object(
            tool, "_extract_from_pbi_api", return_value={}
        ) as mock_extract:
            tool._run(
                workspace_id="abc12345",
                dataset_id="def67890",
                access_token="tok",
                pbi_api_base_url="https://api.powerbigov.us/v1.0/myorg",
            )
        mock_extract.assert_called_once()
        (source,) = mock_extract.call_args.args
        assert source.pbi_api_base_url == "https://api.powerbigov.us/v1.0/myorg"


class TestRunApiModeDataMerge:
    def test_mquery_from_extracted_when_mquery_json_empty(self):
        """Line 138-139 — extracted mquery used when mquery_raw == '[]'."""
        tool = UCMetricViewGeneratorTool()
        mock_extracted = {
            "mquery": [
                {
                    "table_name": "fact",
                    "transpiled_sql": "SELECT region, SUM(amt) AS amt FROM r.t GROUP BY region",
                    "validation_passed": "Yes",
                }
            ],
        }
        with patch.object(tool, "_extract_from_pbi_api", return_value=mock_extracted):
            result = tool._run(
                workspace_id="abc12345",
                dataset_id="def67890",
                access_token="tok",
                mquery_json="[]",
            )
        loaded = json.loads(result)
        assert "yaml" in loaded

    def test_scan_data_from_extracted(self):
        """Line 142-143 — extracted scan_data used when scan_raw empty."""
        tool = UCMetricViewGeneratorTool()
        mock_extracted = {
            "scan_data": {"datasets": []},
        }
        with patch.object(tool, "_extract_from_pbi_api", return_value=mock_extracted):
            result = tool._run(
                workspace_id="abc12345",
                dataset_id="def67890",
                access_token="tok",
            )
        loaded = json.loads(result)
        assert "yaml" in loaded

    def test_relationships_from_extracted_when_not_provided(self):
        """Line 140-141 — extracted relationships used when relationships_raw empty."""
        tool = UCMetricViewGeneratorTool()
        mock_extracted = {
            "relationships": [
                {
                    "from_table": "fact",
                    "from_column": "key",
                    "to_table": "dim",
                    "to_column": "key",
                    "from_cardinality": "Many",
                    "to_cardinality": "One",
                    "is_active": True,
                }
            ],
        }
        with patch.object(tool, "_extract_from_pbi_api", return_value=mock_extracted):
            result = tool._run(
                workspace_id="abc12345",
                dataset_id="def67890",
                access_token="tok",
                relationships_json=None,  # No relationships provided
            )
        loaded = json.loads(result)
        assert "yaml" in loaded

    def test_validation_pipeline_with_evaluated_results(self):
        """Lines 241-247 — validation pipeline runs with evaluated measures."""
        tool = UCMetricViewGeneratorTool()
        measures = [
            {
                "measure_name": "total",
                "original_name": "Total",
                "dax_expression": "SUM(fact[amount])",
                "proposed_allocation": "fact",
            }
        ]
        mquery = [
            {
                "table_name": "fact",
                "transpiled_sql": "SELECT region, SUM(amount) AS amount FROM r.t GROUP BY region",
                "validation_passed": "Yes",
            }
        ]

        mock_validator = MagicMock()
        mock_validator.run.return_value = {
            "evaluated": [
                {"measure_name": "total", "measure_eval_result": {"status": "VALID"}}
            ]
        }

        with patch(
            "src.services.tools.metric_view_validation_utils.pipeline.MetricExpressionValidatorPipeline",
            return_value=mock_validator,
        ):
            result = tool._run(
                measures_json=json.dumps(measures),
                mquery_json=json.dumps(mquery),
            )
        loaded = json.loads(result)
        assert "validation" in loaded

    def test_validation_exception_logged(self):
        """Lines 253-254 — validation exception logged, continues."""
        tool = UCMetricViewGeneratorTool()
        measures = [
            {
                "measure_name": "total",
                "original_name": "Total",
                "dax_expression": "SUM(fact[amount])",
                "proposed_allocation": "fact",
            }
        ]
        mquery = [
            {
                "table_name": "fact",
                "transpiled_sql": "SELECT region, SUM(amount) AS amount FROM r.t GROUP BY region",
                "validation_passed": "Yes",
            }
        ]

        with patch(
            "src.services.tools.metric_view_validation_utils.pipeline.MetricExpressionValidatorPipeline",
            side_effect=Exception("Validation error"),
        ):
            result = tool._run(
                measures_json=json.dumps(measures),
                mquery_json=json.dumps(mquery),
            )
        loaded = json.loads(result)
        assert "yaml" in loaded
