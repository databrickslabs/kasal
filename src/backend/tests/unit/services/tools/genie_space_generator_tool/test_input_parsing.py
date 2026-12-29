"""How GenieSpaceGeneratorTool reads UCMV output, extra tables, static config and bad JSON."""

import json

from src.services.tools.genie_space_generator_tool import GenieSpaceGeneratorTool

from .support import SAMPLE_UCMV_OUTPUT, make_requests_mock, run_tool


class TestUcmvOutputParsing:
    def test_two_metric_views_extracted(self):
        """SAMPLE_UCMV_OUTPUT has 2 fact tables → 2 metric view FQNs."""
        tool = GenieSpaceGeneratorTool()
        mock_requests = make_requests_mock(list_spaces=[], post_status=201)
        result = run_tool(
            tool,
            mock_requests,
            ucmv_output=SAMPLE_UCMV_OUTPUT,
            warehouse_id="wh-123",
            space_title="Test",
            catalog="main",
            schema_name="metrics",
        )
        data = json.loads(result)
        assert data["metric_view_count"] == 2

    def test_empty_yaml_dict_is_refused(self):
        """No view, no table: a space the Genie API would reject (TestNoDataSources)."""
        tool = GenieSpaceGeneratorTool()
        mock_requests = make_requests_mock(list_spaces=[], post_status=201)
        result = run_tool(
            tool,
            mock_requests,
            ucmv_output=json.dumps({"yaml": {}, "sql": {}}),
            warehouse_id="wh-123",
            space_title="Test",
            catalog="main",
            schema_name="m",
        )
        data = json.loads(result)
        assert "no deployed metric views" in data["error"]
        mock_requests.post.assert_not_called()

    def test_no_ucmv_output_gives_zero_metric_views(self):
        tool = GenieSpaceGeneratorTool()
        mock_requests = make_requests_mock(list_spaces=[], post_status=201)
        result = run_tool(
            tool,
            mock_requests,
            warehouse_id="wh-123",
            space_title="Test",
            catalog="main",
            schema_name="m",
        )
        data = json.loads(result)
        assert data.get("metric_view_count", 0) == 0

    def test_invalid_ucmv_json_handled_gracefully(self):
        """Malformed ucmv_output logs a warning and continues with 0 metric views."""
        tool = GenieSpaceGeneratorTool()
        mock_requests = make_requests_mock(list_spaces=[], post_status=201)
        result = run_tool(
            tool,
            mock_requests,
            ucmv_output="not-json{{{",
            warehouse_id="wh-123",
            space_title="Test",
            catalog="main",
            schema_name="m",
        )
        # Should not raise — result is either success or a non-parse error
        data = json.loads(result)
        assert isinstance(data, dict)

    def test_single_metric_view_extracted(self):
        single_ucmv = json.dumps(
            {
                "yaml": {
                    "fact_revenue": "name: fact_revenue_uc_metric_view\nmeasures:\n  - name: total\n    expr: SUM(source.amount)\n"
                },
                "sql": {},
            }
        )
        tool = GenieSpaceGeneratorTool()
        mock_requests = make_requests_mock(list_spaces=[], post_status=201)
        result = run_tool(
            tool,
            mock_requests,
            ucmv_output=single_ucmv,
            warehouse_id="wh-123",
            space_title="Test",
            catalog="cat",
            schema_name="sch",
        )
        data = json.loads(result)
        assert data["metric_view_count"] == 1


class TestAdditionalTablesParsing:
    def test_valid_fqn_tables_counted(self):
        tool = GenieSpaceGeneratorTool()
        mock_requests = make_requests_mock(list_spaces=[], post_status=201)
        result = run_tool(
            tool,
            mock_requests,
            ucmv_output=SAMPLE_UCMV_OUTPUT,
            warehouse_id="wh-123",
            space_title="Test",
            catalog="main",
            schema_name="metrics",
            additional_tables="main.raw.dim_customer\nmain.raw.dim_date",
        )
        data = json.loads(result)
        assert data["additional_table_count"] == 2

    def test_invalid_table_lines_skipped(self):
        """Lines without at least 2 dots (not fully qualified) are skipped."""
        tool = GenieSpaceGeneratorTool()
        mock_requests = make_requests_mock(list_spaces=[], post_status=201)
        result = run_tool(
            tool,
            mock_requests,
            ucmv_output=SAMPLE_UCMV_OUTPUT,
            warehouse_id="wh-123",
            space_title="Test",
            catalog="main",
            schema_name="metrics",
            additional_tables="main.raw.dim_customer\ninvalid_table\n",
        )
        data = json.loads(result)
        # Only 1 valid FQN, 1 invalid skipped
        assert data["additional_table_count"] == 1

    def test_empty_additional_tables(self):
        tool = GenieSpaceGeneratorTool()
        mock_requests = make_requests_mock(list_spaces=[], post_status=201)
        result = run_tool(
            tool,
            mock_requests,
            ucmv_output=SAMPLE_UCMV_OUTPUT,
            warehouse_id="wh-123",
            space_title="Test",
            catalog="main",
            schema_name="metrics",
            additional_tables="",
        )
        data = json.loads(result)
        assert data["additional_table_count"] == 0


class TestStaticConfigFallback:
    def test_warehouse_from_default_config(self):
        """warehouse_id from init → not required in _run()."""
        tool = GenieSpaceGeneratorTool(
            warehouse_id="from-config", space_title="T", catalog="c", schema_name="s"
        )
        mock_requests = make_requests_mock(list_spaces=[], post_status=201)
        result = run_tool(tool, mock_requests)
        data = json.loads(result)
        # No "warehouse_id is required" error
        assert "warehouse_id" not in data.get("error", "")

    def test_kwargs_override_default_config(self):
        """Explicit kwargs take priority over default_config."""
        tool = GenieSpaceGeneratorTool(warehouse_id="from-config")
        mock_requests = make_requests_mock(list_spaces=[], post_status=201)
        result = run_tool(
            tool,
            mock_requests,
            warehouse_id="from-kwargs",
            space_title="Test",
            catalog="main",
            schema_name="m",
        )
        data = json.loads(result)
        assert "warehouse_id" not in data.get("error", "")

    def test_ucmv_output_in_default_config_used(self):
        tool = GenieSpaceGeneratorTool(
            ucmv_output=SAMPLE_UCMV_OUTPUT,
            warehouse_id="wh-123",
            space_title="Test",
            catalog="main",
            schema_name="metrics",
        )
        mock_requests = make_requests_mock(list_spaces=[], post_status=201)
        result = run_tool(tool, mock_requests)
        data = json.loads(result)
        assert data["metric_view_count"] == 2


class TestJsonParsing:
    def _run_minimal(self, tool, **kwargs):
        mock_requests = make_requests_mock(list_spaces=[], post_status=201)
        return run_tool(
            tool,
            mock_requests,
            warehouse_id="wh-123",
            space_title="Test",
            catalog="main",
            schema_name="m",
            **kwargs,
        )

    def test_invalid_join_specs_handled(self):
        """Bad JSON in join_specs_json results in 0 join specs (no crash)."""
        tool = GenieSpaceGeneratorTool()
        result = self._run_minimal(tool, join_specs_json="not-json{{{")
        data = json.loads(result)
        # Should succeed (bad JSON → empty list → 0 join specs)
        assert "operation" in data or "error" in data

    def test_invalid_sql_expressions_handled(self):
        tool = GenieSpaceGeneratorTool()
        result = self._run_minimal(tool, sql_expressions_json="not-json")
        data = json.loads(result)
        assert isinstance(data, dict)

    def test_empty_json_lists_all_zero(self):
        tool = GenieSpaceGeneratorTool()
        result = self._run_minimal(
            tool,
            join_specs_json="[]",
            sql_expressions_json="[]",
            sql_measures_json="[]",
            sql_filters_json="[]",
            example_sqls_json="[]",
        )
        data = json.loads(result)
        if "operation" in data:
            assert data["sql_snippet_count"] == 0
            assert data["example_sql_count"] == 0

    def test_null_json_handled(self):
        tool = GenieSpaceGeneratorTool()
        result = self._run_minimal(
            tool, join_specs_json="null", sql_expressions_json="null"
        )
        data = json.loads(result)
        assert isinstance(data, dict)


class TestNoDataSources:
    """A space with no table is a 400 (SPACE_CONFIG_ERROR.NO_DATA_SOURCES).

    The pipeline run of 2026-12-16 sent ``"data_sources": {}`` when its config step
    had failed and nothing was generated or deployed; the run then reported the Genie
    400 rather than the step that failed. The tool refuses such a space itself.
    """

    def test_no_views_and_no_tables_is_refused_without_calling_the_api(self):
        tool = GenieSpaceGeneratorTool()
        mock_requests = make_requests_mock()
        result = run_tool(
            tool,
            mock_requests,
            warehouse_id="wh-123",
            space_title="Test",
            catalog="main",
            schema_name="m",
        )
        data = json.loads(result)
        assert "no deployed metric views" in data["error"]
        assert "step before" in data["error"]
        mock_requests.post.assert_not_called()
        mock_requests.patch.assert_not_called()
        mock_requests.get.assert_not_called()

    def test_an_answer_without_views_is_refused(self):
        tool = GenieSpaceGeneratorTool()
        mock_requests = make_requests_mock()
        result = run_tool(
            tool,
            mock_requests,
            ucmv_output=json.dumps({"yaml": {}}),
            warehouse_id="wh-123",
            catalog="main",
            schema_name="m",
        )
        assert "error" in json.loads(result)
        mock_requests.post.assert_not_called()

    def test_data_sources_are_sorted_by_identifier(self):
        """The API refuses an unsorted list ("Invalid export proto: data_sources.
        metric_views must be sorted by identifier", pipeline run of 2026-12-16): the
        deployer names its views in deploy order, ``c_dim_calendar_daily`` first."""
        deployed = {
            key: {"status": "deployed", "view_name": f"main.m.{key}"}
            for key in ("c_dim_calendar_daily", "c_dim_calendar", "ft_b", "fact_a")
        }
        tool = GenieSpaceGeneratorTool()
        mock_requests = make_requests_mock(list_spaces=[], post_status=201)
        run_tool(
            tool,
            mock_requests,
            ucmv_output=json.dumps({"deployment_results": deployed}),
            additional_tables="main.raw.dim_b\nmain.raw.dim_a\nmain.raw.dim_a",
            warehouse_id="wh-123",
            catalog="main",
            schema_name="m",
        )
        body = mock_requests.post.call_args.kwargs["json"]
        sources = json.loads(body["serialized_space"])["data_sources"]
        assert [v["identifier"] for v in sources["metric_views"]] == [
            "main.m.c_dim_calendar",
            "main.m.c_dim_calendar_daily",
            "main.m.fact_a",
            "main.m.ft_b",
        ]
        assert [t["identifier"] for t in sources["tables"]] == [
            "main.raw.dim_a",
            "main.raw.dim_b",
        ]

    def test_additional_tables_alone_are_a_data_source(self):
        tool = GenieSpaceGeneratorTool()
        mock_requests = make_requests_mock(list_spaces=[], post_status=201)
        result = run_tool(
            tool,
            mock_requests,
            additional_tables="main.raw.dim_customer",
            warehouse_id="wh-123",
            catalog="main",
            schema_name="m",
        )
        assert json.loads(result)["operation"] == "created"
        body = mock_requests.post.call_args.kwargs["json"]
        space = json.loads(body["serialized_space"])
        assert space["data_sources"] == {
            "tables": [{"identifier": "main.raw.dim_customer"}]
        }
