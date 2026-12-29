"""GenieSpaceGeneratorTool creating a new Genie space (POST) and updating one (PATCH)."""

import json

from src.services.tools.genie_space_generator_tool import GenieSpaceGeneratorTool

from .support import (
    SAMPLE_EXAMPLE_SQLS,
    SAMPLE_SQL_EXPRESSIONS,
    SAMPLE_SQL_FILTERS,
    SAMPLE_SQL_MEASURES,
    SAMPLE_UCMV_OUTPUT,
    make_requests_mock,
    run_tool,
)


class TestCreateNewSpace:
    def test_create_returns_space_id(self):
        tool = GenieSpaceGeneratorTool()
        mock_requests = make_requests_mock(list_spaces=[], post_status=201)
        result = run_tool(
            tool,
            mock_requests,
            ucmv_output=SAMPLE_UCMV_OUTPUT,
            warehouse_id="wh-abc123",
            space_title="Test Space",
            catalog="main",
            schema_name="metrics",
        )
        data = json.loads(result)
        assert "space_id" in data
        assert data["space_id"] == "new-space-001"

    def test_create_returns_url(self):
        tool = GenieSpaceGeneratorTool()
        mock_requests = make_requests_mock(list_spaces=[], post_status=201)
        result = run_tool(
            tool,
            mock_requests,
            ucmv_output=SAMPLE_UCMV_OUTPUT,
            warehouse_id="wh-abc123",
            space_title="Test Space",
            catalog="main",
            schema_name="metrics",
        )
        data = json.loads(result)
        assert "url" in data
        assert "genie/rooms/new-space-001" in data["url"]

    def test_create_operation_is_created(self):
        tool = GenieSpaceGeneratorTool()
        mock_requests = make_requests_mock(list_spaces=[], post_status=201)
        result = run_tool(
            tool,
            mock_requests,
            ucmv_output=SAMPLE_UCMV_OUTPUT,
            warehouse_id="wh-abc123",
            space_title="Test Space",
            catalog="main",
            schema_name="metrics",
        )
        data = json.loads(result)
        assert data["operation"] == "created"

    def test_metric_view_table_count(self):
        tool = GenieSpaceGeneratorTool()
        mock_requests = make_requests_mock(list_spaces=[], post_status=201)
        result = run_tool(
            tool,
            mock_requests,
            ucmv_output=SAMPLE_UCMV_OUTPUT,
            warehouse_id="wh-abc123",
            space_title="Test Space",
            catalog="main",
            schema_name="metrics",
        )
        data = json.loads(result)
        # SAMPLE_UCMV_OUTPUT has 2 tables (fact_sales, fact_orders)
        assert data["metric_view_count"] == 2
        assert data["table_count"] == 2

    def test_additional_tables_counted(self):
        tool = GenieSpaceGeneratorTool()
        mock_requests = make_requests_mock(list_spaces=[], post_status=201)
        result = run_tool(
            tool,
            mock_requests,
            ucmv_output=SAMPLE_UCMV_OUTPUT,
            warehouse_id="wh-abc123",
            space_title="Test Space",
            catalog="main",
            schema_name="metrics",
            additional_tables="main.raw.dim_customer\nmain.raw.dim_date",
        )
        data = json.loads(result)
        assert data["additional_table_count"] == 2
        assert data["table_count"] == 4  # 2 metric views + 2 additional

    def test_sample_questions_counted_newline(self):
        tool = GenieSpaceGeneratorTool()
        mock_requests = make_requests_mock(list_spaces=[], post_status=201)
        result = run_tool(
            tool,
            mock_requests,
            ucmv_output=SAMPLE_UCMV_OUTPUT,
            warehouse_id="wh-abc123",
            space_title="Test Space",
            catalog="main",
            schema_name="metrics",
            sample_questions="Q1\nQ2\nQ3",
        )
        data = json.loads(result)
        assert data["question_count"] == 3

    def test_sample_questions_counted_json_array(self):
        tool = GenieSpaceGeneratorTool()
        mock_requests = make_requests_mock(list_spaces=[], post_status=201)
        result = run_tool(
            tool,
            mock_requests,
            ucmv_output=SAMPLE_UCMV_OUTPUT,
            warehouse_id="wh-abc123",
            space_title="Test Space",
            catalog="main",
            schema_name="metrics",
            sample_questions='["What was revenue?", "Show top 5 customers"]',
        )
        data = json.loads(result)
        assert data["question_count"] == 2

    def test_without_sample_questions_they_are_written_from_the_views(self):
        """No configured questions: each asks about a measure of a view in the space."""
        tool = GenieSpaceGeneratorTool()
        mock_requests = make_requests_mock(list_spaces=[], post_status=201)
        result = run_tool(
            tool,
            mock_requests,
            ucmv_output=SAMPLE_UCMV_OUTPUT,
            warehouse_id="wh-abc123",
            space_title="Test Space",
            catalog="main",
            schema_name="metrics",
        )
        data = json.loads(result)
        assert data["sample_questions"] == ["What is the total?"]
        assert data["question_count"] == 1
        space = json.loads(data["cicd_serialized_space"])
        assert [q["question"] for q in space["config"]["sample_questions"]] == [
            ["What is the total?"]
        ]

    def test_sql_snippets_counted(self):
        tool = GenieSpaceGeneratorTool()
        mock_requests = make_requests_mock(list_spaces=[], post_status=201)
        result = run_tool(
            tool,
            mock_requests,
            ucmv_output=SAMPLE_UCMV_OUTPUT,
            warehouse_id="wh-abc123",
            space_title="Test Space",
            catalog="main",
            schema_name="metrics",
            sql_expressions_json=SAMPLE_SQL_EXPRESSIONS,
            sql_measures_json=SAMPLE_SQL_MEASURES,
            sql_filters_json=SAMPLE_SQL_FILTERS,
        )
        data = json.loads(result)
        assert data["sql_snippet_count"] == 3  # 1 expr + 1 measure + 1 filter

    def test_example_sqls_counted(self):
        tool = GenieSpaceGeneratorTool()
        mock_requests = make_requests_mock(list_spaces=[], post_status=201)
        result = run_tool(
            tool,
            mock_requests,
            ucmv_output=SAMPLE_UCMV_OUTPUT,
            warehouse_id="wh-abc123",
            space_title="Test Space",
            catalog="main",
            schema_name="metrics",
            example_sqls_json=SAMPLE_EXAMPLE_SQLS,
        )
        data = json.loads(result)
        assert data["example_sql_count"] == 1

    def test_post_200_also_accepted(self):
        tool = GenieSpaceGeneratorTool()
        mock_requests = make_requests_mock(list_spaces=[], post_status=200)
        result = run_tool(
            tool,
            mock_requests,
            ucmv_output=SAMPLE_UCMV_OUTPUT,
            warehouse_id="wh-abc123",
            space_title="Test",
            catalog="main",
            schema_name="m",
        )
        data = json.loads(result)
        assert data.get("operation") == "created"


class TestUpdateExistingSpace:
    def test_update_operation_is_updated(self):
        tool = GenieSpaceGeneratorTool()
        existing = [
            {"space_id": "existing-space-001", "display_name": "Existing Space"}
        ]
        mock_requests = make_requests_mock(list_spaces=existing, patch_status=200)
        result = run_tool(
            tool,
            mock_requests,
            ucmv_output=SAMPLE_UCMV_OUTPUT,
            warehouse_id="wh-abc123",
            space_title="Existing Space",
            catalog="main",
            schema_name="metrics",
        )
        data = json.loads(result)
        assert data["operation"] == "updated"

    def test_update_returns_existing_space_id(self):
        tool = GenieSpaceGeneratorTool()
        existing = [
            {"space_id": "existing-space-001", "display_name": "Existing Space"}
        ]
        mock_requests = make_requests_mock(list_spaces=existing, patch_status=200)
        result = run_tool(
            tool,
            mock_requests,
            ucmv_output=SAMPLE_UCMV_OUTPUT,
            warehouse_id="wh-abc123",
            space_title="Existing Space",
            catalog="main",
            schema_name="metrics",
        )
        data = json.loads(result)
        assert data["space_id"] == "existing-space-001"

    def test_no_title_match_creates_new(self):
        """A different title in the existing list — no match → POST."""
        tool = GenieSpaceGeneratorTool()
        existing = [{"space_id": "other-space", "display_name": "Other Space"}]
        mock_requests = make_requests_mock(list_spaces=existing, post_status=201)
        result = run_tool(
            tool,
            mock_requests,
            ucmv_output=SAMPLE_UCMV_OUTPUT,
            warehouse_id="wh-abc123",
            space_title="My New Space",
            catalog="main",
            schema_name="metrics",
        )
        data = json.loads(result)
        assert data["operation"] == "created"

    def test_empty_spaces_list_creates_new(self):
        tool = GenieSpaceGeneratorTool()
        mock_requests = make_requests_mock(list_spaces=[], post_status=201)
        result = run_tool(
            tool,
            mock_requests,
            ucmv_output=SAMPLE_UCMV_OUTPUT,
            warehouse_id="wh-abc123",
            space_title="Test",
            catalog="main",
            schema_name="m",
        )
        data = json.loads(result)
        assert data["operation"] == "created"
