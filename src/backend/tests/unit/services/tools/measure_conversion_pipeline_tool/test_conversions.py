"""MeasureConversionPipelineTool conversions from Power BI and YAML to DAX, SQL and UC metrics."""

from unittest.mock import Mock, patch

from .support import PipelineToolCase


class TestPipelineToolConversions(PipelineToolCase):
    """Successful Power BI and YAML conversions to DAX, SQL and UC metrics."""

    @patch("src.services.tools.measure_conversion_pipeline_tool.ConversionPipeline")
    def test_run_powerbi_to_dax_success(self, mock_pipeline_class, tool):
        """Test _run Power BI to DAX conversion"""
        mock_pipeline = Mock()
        mock_pipeline_class.return_value = mock_pipeline
        tool._pipeline = mock_pipeline

        mock_pipeline.execute.return_value = {
            "success": True,
            "output": [
                {
                    "name": "Total Sales",
                    "expression": "SUM(Sales[Amount])",
                    "description": "Total sales",
                }
            ],
            "measure_count": 1,
            "errors": [],
        }

        self._set_default_config(
            tool,
            inbound_connector="powerbi",
            powerbi_semantic_model_id="model123",
            powerbi_group_id="workspace456",
            powerbi_tenant_id="tenant123",
            powerbi_client_id="client456",
            powerbi_client_secret="secret789",
            outbound_format="dax",
        )
        result = tool._run()

        assert "Power BI Measures" in result
        assert "DAX" in result
        assert "Total Sales" in result
        assert "SUM(Sales[Amount])" in result

    @patch("src.services.tools.measure_conversion_pipeline_tool.ConversionPipeline")
    def test_run_powerbi_to_sql_success(self, mock_pipeline_class, tool):
        """Test _run Power BI to SQL conversion"""
        mock_pipeline = Mock()
        mock_pipeline_class.return_value = mock_pipeline
        tool._pipeline = mock_pipeline

        mock_pipeline.execute.return_value = {
            "success": True,
            "output": "SELECT SUM(amount) as total_sales FROM sales",
            "measure_count": 1,
            "errors": [],
        }

        self._set_default_config(
            tool,
            inbound_connector="powerbi",
            powerbi_semantic_model_id="model123",
            powerbi_group_id="workspace456",
            powerbi_tenant_id="tenant123",
            powerbi_client_id="client456",
            powerbi_client_secret="secret789",
            outbound_format="sql",
            sql_dialect="databricks",
        )
        result = tool._run()

        assert "Power BI Measures" in result
        assert "SQL" in result
        assert "SELECT SUM(amount)" in result

    @patch("src.services.tools.measure_conversion_pipeline_tool.ConversionPipeline")
    def test_run_powerbi_to_uc_metrics_success(self, mock_pipeline_class, tool):
        """Test _run Power BI to UC Metrics conversion"""
        mock_pipeline = Mock()
        mock_pipeline_class.return_value = mock_pipeline
        tool._pipeline = mock_pipeline

        mock_pipeline.execute.return_value = {
            "success": True,
            "output": "version: 0.1\nmeasures:\n  - name: total_sales",
            "measure_count": 1,
            "errors": [],
        }

        self._set_default_config(
            tool,
            inbound_connector="powerbi",
            powerbi_semantic_model_id="model123",
            powerbi_group_id="workspace456",
            powerbi_tenant_id="tenant123",
            powerbi_client_id="client456",
            powerbi_client_secret="secret789",
            outbound_format="uc_metrics",
            uc_catalog="main",
            uc_schema="sales",
        )
        result = tool._run()

        assert "Power BI Measures" in result
        assert "UC Metrics" in result
        assert "version: 0.1" in result

    @patch("src.services.converters.formats.powerbi.DAXGenerator")
    @patch("src.services.converters.common.transformers.yaml.YAMLKPIParser")
    def test_run_yaml_to_dax_success(
        self, mock_yaml_parser_class, mock_dax_generator_class, tool
    ):
        """Test _run YAML to DAX conversion"""
        # Mock YAML parser
        mock_parser = Mock()
        mock_yaml_parser_class.return_value = mock_parser

        mock_definition = Mock()
        mock_kpi = Mock()
        mock_kpi.technical_name = "total_sales"
        mock_definition.kpis = [mock_kpi]
        mock_parser.parse_content.return_value = mock_definition

        # Mock DAX generator
        mock_generator = Mock()
        mock_dax_generator_class.return_value = mock_generator

        mock_dax_measure = Mock()
        mock_dax_measure.name = "Total Sales"
        mock_dax_measure.dax_formula = "SUM(Sales[Amount])"
        mock_dax_measure.description = "Total sales amount"
        mock_generator.generate_dax_measure.return_value = mock_dax_measure

        self._set_default_config(
            tool,
            inbound_connector="yaml",
            outbound_format="dax",
        )
        result = tool._run(
            yaml_content="version: 0.1\nkpis:\n  - technical_name: total_sales",
        )

        assert "YAML Measures" in result
        assert "DAX" in result
        assert "Total Sales" in result

    @patch("src.services.converters.formats.sql.SQLTranslationOptions")
    @patch("src.services.converters.formats.sql.SQLGenerator")
    @patch("src.services.converters.common.transformers.yaml.YAMLKPIParser")
    def test_run_yaml_to_sql_success(
        self, mock_yaml_parser_class, mock_sql_generator_class, mock_options_class, tool
    ):
        """Test _run YAML to SQL conversion"""
        # Mock YAML parser
        mock_parser = Mock()
        mock_yaml_parser_class.return_value = mock_parser

        mock_definition = Mock()
        mock_kpi = Mock()
        mock_definition.kpis = [mock_kpi]
        mock_parser.parse_content.return_value = mock_definition

        # Mock SQL generator
        mock_generator = Mock()
        mock_sql_generator_class.return_value = mock_generator

        mock_result = Mock()
        mock_result.measures_count = 1
        mock_result.queries_count = 1

        # Mock SQL query object
        mock_query = Mock()
        mock_query.to_sql.return_value = "SELECT SUM(amount) as total FROM sales"
        mock_query.original_kbi = mock_kpi
        mock_kpi.technical_name = "total_sales"

        mock_result.sql_queries = [mock_query]
        mock_generator.generate_sql_from_kbi_definition.return_value = mock_result

        self._set_default_config(
            tool,
            inbound_connector="yaml",
            outbound_format="sql",
            sql_dialect="databricks",
        )
        result = tool._run(
            yaml_content="version: 0.1\nkpis: []",
        )

        assert "YAML Measures" in result
        assert "SQL" in result

    @patch("src.services.converters.formats.uc_metrics.UCMetricsGenerator")
    @patch("src.services.converters.common.transformers.yaml.YAMLKPIParser")
    def test_run_yaml_to_uc_metrics_success(
        self, mock_yaml_parser_class, mock_uc_generator_class, tool
    ):
        """Test _run YAML to UC Metrics conversion"""
        # Mock YAML parser
        mock_parser = Mock()
        mock_yaml_parser_class.return_value = mock_parser

        mock_definition = Mock()
        mock_definition.kpis = [Mock()]
        mock_parser.parse_content.return_value = mock_definition

        # Mock UC Metrics generator
        mock_generator = Mock()
        mock_uc_generator_class.return_value = mock_generator
        mock_generator.generate_consolidated_uc_metrics.return_value = Mock()
        mock_generator.format_consolidated_uc_metrics_yaml.return_value = (
            "version: 0.1\nmeasures: []"
        )

        self._set_default_config(
            tool,
            inbound_connector="yaml",
            outbound_format="uc_metrics",
            uc_catalog="main",
            uc_schema="default",
        )
        result = tool._run(
            yaml_content="version: 0.1\nkpis: []",
        )

        assert "YAML Measures" in result
        assert "UC Metrics" in result

    @patch("src.services.tools.measure_conversion_pipeline_tool.ConversionPipeline")
    def test_run_preconfigured_tool_without_parameters(
        self, mock_pipeline_class, tool_preconfigured_powerbi_to_sql
    ):
        """Test _run with pre-configured tool using no runtime parameters"""
        tool = tool_preconfigured_powerbi_to_sql
        mock_pipeline = Mock()
        mock_pipeline_class.return_value = mock_pipeline
        tool._pipeline = mock_pipeline

        mock_pipeline.execute.return_value = {
            "success": True,
            "output": "SELECT * FROM table",
            "measure_count": 1,
            "errors": [],
        }

        # Call with no parameters - should use pre-configured values
        result = tool._run()

        assert "Error" not in result
        # Verify it used pre-configured values
        mock_pipeline.execute.assert_called_once()

    @patch("src.services.tools.measure_conversion_pipeline_tool.ConversionPipeline")
    def test_run_preconfigured_tool_override_parameters(
        self, mock_pipeline_class, tool_preconfigured_powerbi_to_sql
    ):
        """Test _run with pre-configured tool overriding parameters at runtime"""
        tool = tool_preconfigured_powerbi_to_sql
        mock_pipeline = Mock()
        mock_pipeline_class.return_value = mock_pipeline
        tool._pipeline = mock_pipeline

        mock_pipeline.execute.return_value = {
            "success": True,
            "output": "SELECT * FROM table",
            "measure_count": 1,
            "errors": [],
        }

        # Override sql_dialect at runtime
        result = tool._run(sql_dialect="postgresql")

        assert "Error" not in result
        call_args = mock_pipeline.execute.call_args
        assert call_args[1]["outbound_params"]["dialect"] == "postgresql"
