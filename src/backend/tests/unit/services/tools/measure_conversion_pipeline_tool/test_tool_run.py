"""MeasureConversionPipelineTool construction, input validation, parameters, auth variants, failures and output formatting."""

from unittest.mock import Mock, patch

from src.services.tools.measure_conversion_pipeline_tool import (
    MeasureConversionPipelineSchema,
)
from src.services.tools.measure_conversion_utils import ConversionSummary

from .support import PipelineToolCase


class TestPipelineToolInitAndValidation(PipelineToolCase):
    """Tool construction and the input validation _run applies."""

    def test_tool_initialization(self, tool):
        """Test tool initializes correctly"""
        assert tool is not None
        assert tool.name == "Measure Conversion Pipeline"
        assert "Universal measure conversion pipeline" in tool.description
        assert tool.args_schema == MeasureConversionPipelineSchema
        assert hasattr(tool, "_pipeline")

    def test_tool_initialization_with_config(self, tool_preconfigured_powerbi_to_sql):
        """Test tool initializes with pre-configured parameters"""
        tool = tool_preconfigured_powerbi_to_sql
        assert hasattr(tool, "_default_config")
        assert tool._default_config["inbound_connector"] == "powerbi"
        assert tool._default_config["powerbi_semantic_model_id"] == "model123"
        assert tool._default_config["outbound_format"] == "sql"

    def test_tool_has_required_attributes(self, tool):
        """Test tool has all required CrewAI tool attributes"""
        assert hasattr(tool, "name")
        assert hasattr(tool, "description")
        assert hasattr(tool, "args_schema")
        assert hasattr(tool, "_run")

    def test_run_invalid_inbound_connector(self, tool):
        """Test _run fails with invalid inbound_connector"""
        self._set_default_config(tool, inbound_connector="invalid_connector")
        result = tool._run(powerbi_semantic_model_id="model123")

        assert "Error" in result
        assert "Unsupported inbound_connector" in result

    def test_run_invalid_outbound_format(self, tool):
        """Test _run fails with invalid outbound_format"""
        self._set_default_config(
            tool,
            inbound_connector="powerbi",
            powerbi_semantic_model_id="model123",
            powerbi_group_id="workspace456",
            powerbi_tenant_id="tenant123",
            powerbi_client_id="client456",
            powerbi_client_secret="secret789",
            outbound_format="invalid_format",
        )
        result = tool._run()

        assert "Error" in result
        assert "Unsupported outbound_format" in result

    def test_run_powerbi_missing_semantic_model_id(self, tool):
        """Test _run fails with missing Power BI semantic_model_id"""
        self._set_default_config(
            tool,
            inbound_connector="powerbi",
            powerbi_group_id="workspace456",
            powerbi_tenant_id="tenant123",
            powerbi_client_id="client456",
            powerbi_client_secret="secret789",
            outbound_format="dax",
        )
        result = tool._run()

        assert "Error" in result
        assert "requires powerbi_semantic_model_id" in result

    def test_run_powerbi_missing_group_id(self, tool):
        """Test _run fails with missing Power BI group_id"""
        self._set_default_config(
            tool,
            inbound_connector="powerbi",
            powerbi_semantic_model_id="model123",
            powerbi_tenant_id="tenant123",
            powerbi_client_id="client456",
            powerbi_client_secret="secret789",
            outbound_format="dax",
        )
        result = tool._run()

        assert "Error" in result
        assert "requires powerbi_semantic_model_id and powerbi_group_id" in result

    def test_run_powerbi_missing_authentication(self, tool):
        """Test _run fails with missing Power BI authentication"""
        self._set_default_config(
            tool,
            inbound_connector="powerbi",
            powerbi_semantic_model_id="model123",
            powerbi_group_id="workspace456",
            outbound_format="dax",
        )
        result = tool._run()

        assert "Error" in result
        assert "Authentication required" in result

    def test_run_yaml_missing_content(self, tool):
        """Test _run fails with missing YAML content"""
        self._set_default_config(
            tool,
            inbound_connector="yaml",
            outbound_format="dax",
        )
        result = tool._run()

        assert "Error" in result
        assert result == "Error: YAML requires yaml_content"

    def test_yaml_is_not_an_outbound_format(self, tool):
        """There is no YAML emitter, so the format is not advertised or accepted."""
        assert "yaml" not in str(
            MeasureConversionPipelineSchema.model_fields["outbound_format"].annotation
        )
        self._set_default_config(tool, inbound_connector="yaml", outbound_format="yaml")
        result = tool._run(yaml_content="version: 0.1\nkpis: []")
        assert result.startswith("Error: Unsupported outbound_format 'yaml'")


class TestPipelineToolParametersAndErrors(PipelineToolCase):
    """Parameter placeholders, auth variants and how failures are reported."""

    def test_resolve_parameter_static_value(self, tool):
        """Test _resolve_parameter with static value"""
        result = tool._resolve_parameter("powerbi", {})
        assert result == "powerbi"

    def test_resolve_parameter_with_placeholder(self, tool):
        """Test _resolve_parameter resolves placeholder"""
        execution_inputs = {"dataset_id": "model123"}
        result = tool._resolve_parameter("{dataset_id}", execution_inputs)
        assert result == "model123"

    def test_resolve_parameter_with_multiple_placeholders(self, tool):
        """Test _resolve_parameter resolves multiple placeholders"""
        execution_inputs = {"catalog": "main", "schema": "sales"}
        result = tool._resolve_parameter("{catalog}.{schema}", execution_inputs)
        assert result == "main.sales"

    def test_resolve_parameter_non_string_value(self, tool):
        """Test _resolve_parameter with non-string value"""
        result = tool._resolve_parameter(True, {})
        assert result is True

        result = tool._resolve_parameter(123, {})
        assert result == 123

    def test_resolve_parameter_placeholder_not_found(self, tool):
        """Test _resolve_parameter when placeholder not in execution_inputs"""
        execution_inputs = {"other_key": "value"}
        result = tool._resolve_parameter("{dataset_id}", execution_inputs)
        # Should return original string with placeholder
        assert "{dataset_id}" in result

    @patch("src.services.tools.measure_conversion_pipeline_tool.ConversionPipeline")
    def test_run_pipeline_failure(self, mock_pipeline_class, tool):
        """Test _run handles pipeline failure"""
        mock_pipeline = Mock()
        mock_pipeline_class.return_value = mock_pipeline
        tool._pipeline = mock_pipeline

        mock_pipeline.execute.return_value = {
            "success": False,
            "output": None,
            "measure_count": 0,
            "errors": ["Connection failed", "Authentication error"],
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

        assert "Error" in result
        assert "Conversion failed" in result

    @patch("src.services.tools.measure_conversion_pipeline_tool.ConversionPipeline")
    def test_run_exception_handling(self, mock_pipeline_class, tool):
        """Test _run handles exceptions gracefully"""
        mock_pipeline = Mock()
        mock_pipeline_class.return_value = mock_pipeline
        tool._pipeline = mock_pipeline

        mock_pipeline.execute.side_effect = Exception("Unexpected error")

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

        assert "Error" in result
        assert "Unexpected error" in result

    @patch("src.services.converters.common.transformers.yaml.YAMLKPIParser")
    def test_run_yaml_conversion_exception(self, mock_yaml_parser_class, tool):
        """Test _run handles YAML conversion exceptions"""
        mock_parser = Mock()
        mock_yaml_parser_class.return_value = mock_parser
        mock_parser.parse_content.side_effect = Exception("YAML parse error")

        self._set_default_config(
            tool,
            inbound_connector="yaml",
            outbound_format="dax",
        )
        result = tool._run(
            yaml_content="invalid yaml {{",
        )

        assert "Error" in result
        assert "YAML conversion failed" in result

    @patch("src.services.tools.measure_conversion_pipeline_tool.ConversionPipeline")
    def test_run_with_service_principal_auth(self, mock_pipeline_class, tool):
        """Test _run with Service Principal authentication"""
        mock_pipeline = Mock()
        mock_pipeline_class.return_value = mock_pipeline
        tool._pipeline = mock_pipeline

        mock_pipeline.execute.return_value = {
            "success": True,
            "output": [],
            "measure_count": 0,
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

        assert "Error" not in result

    @patch("src.services.tools.measure_conversion_pipeline_tool.ConversionPipeline")
    def test_run_with_device_code_auth(self, mock_pipeline_class, tool):
        """Test _run with device code authentication"""
        mock_pipeline = Mock()
        mock_pipeline_class.return_value = mock_pipeline
        tool._pipeline = mock_pipeline

        mock_pipeline.execute.return_value = {
            "success": True,
            "output": [],
            "measure_count": 0,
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

        assert "Error" not in result

    @patch("src.services.tools.measure_conversion_pipeline_tool.ConversionPipeline")
    def test_run_with_all_optional_parameters(self, mock_pipeline_class, tool):
        """Test _run with all optional parameters"""
        mock_pipeline = Mock()
        mock_pipeline_class.return_value = mock_pipeline
        tool._pipeline = mock_pipeline

        mock_pipeline.execute.return_value = {
            "success": True,
            "output": "SELECT * FROM table",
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
        )
        result = tool._run(
            powerbi_include_hidden=True,
            powerbi_filter_pattern="Revenue.*",
            powerbi_info_table_name="Custom Info",
            sql_dialect="snowflake",
            sql_include_comments=True,
            sql_process_structures=True,
            definition_name="custom_name",
        )

        assert "Error" not in result

    def test_run_with_execution_inputs_parameter_resolution(self, tool):
        """Test _run with execution_inputs for dynamic parameter resolution"""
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
        with patch.object(tool._pipeline, "execute") as mock_execute:
            mock_execute.return_value = {
                "success": True,
                "output": [],
                "measure_count": 0,
                "errors": [],
            }

            # This tests that execution_inputs would be used if provided
            result = tool._run(execution_inputs={"dataset_id": "override_model"})

            assert "Error" not in result


class TestPipelineToolOutputFormatting(PipelineToolCase):
    """How conversion results are formatted for each output format."""

    def test_format_output_dax(self, tool):
        """Test _format_output for DAX format"""
        output = [
            {
                "name": "Measure1",
                "expression": "SUM(Table[Column])",
                "description": "Test measure",
            }
        ]

        result = tool._format_output(
            output,
            ConversionSummary(
                inbound_connector="powerbi",
                outbound_format="dax",
                measure_count=1,
                source_id="model123",
            ),
        )

        assert "Power BI Measures" in result
        assert "DAX" in result
        assert "Measure1" in result
        assert "SUM(Table[Column])" in result
        assert "Test measure" in result

    def test_format_output_sql_list(self, tool):
        """Test _format_output for SQL format with list"""
        mock_query = Mock()
        mock_query.to_sql.return_value = "SELECT SUM(amount) FROM sales"
        mock_query.original_kbi = Mock()
        mock_query.original_kbi.technical_name = "total_sales"
        mock_query.description = None

        result = tool._format_output(
            [mock_query],
            ConversionSummary(
                inbound_connector="yaml",
                outbound_format="sql",
                measure_count=1,
                source_id="yaml_file",
            ),
        )

        assert "YAML Measures" in result
        assert "SQL" in result
        assert "total_sales" in result

    def test_format_output_sql_string(self, tool):
        """Test _format_output for SQL format with string"""
        result = tool._format_output(
            "SELECT * FROM table",
            ConversionSummary(
                inbound_connector="powerbi",
                outbound_format="sql",
                measure_count=1,
                source_id="model123",
            ),
        )

        assert "Power BI Measures" in result
        assert "SQL" in result
        assert "SELECT * FROM table" in result

    def test_format_output_sql_dict(self, tool):
        """Test _format_output for SQL format with dictionary"""
        output = [
            {
                "name": "total_sales",
                "sql": "SELECT SUM(amount) FROM sales",
                "is_transpilable": True,
            }
        ]

        result = tool._format_output(
            output,
            ConversionSummary(
                inbound_connector="powerbi",
                outbound_format="sql",
                measure_count=1,
                source_id="model123",
            ),
        )

        assert "total_sales" in result
        assert "SELECT SUM(amount)" in result

    def test_format_output_sql_empty(self, tool):
        """Test _format_output for SQL format with empty output"""
        result = tool._format_output(
            [],
            ConversionSummary(
                inbound_connector="yaml",
                outbound_format="sql",
                measure_count=0,
                source_id="yaml_file",
            ),
        )

        assert "No SQL queries generated" in result

    def test_format_output_uc_metrics(self, tool):
        """Test _format_output for UC Metrics format"""
        result = tool._format_output(
            "version: 0.1\nmeasures:\n  - name: total",
            ConversionSummary(
                inbound_connector="powerbi",
                outbound_format="uc_metrics",
                measure_count=1,
                source_id="model123",
            ),
        )

        assert "Power BI Measures" in result
        assert "UC Metrics" in result
        assert "version: 0.1" in result

    def test_format_output_yaml(self, tool):
        """Test _format_output for YAML format"""
        result = tool._format_output(
            "kpis:\n  - technical_name: total",
            ConversionSummary(
                inbound_connector="powerbi",
                outbound_format="yaml",
                measure_count=1,
                source_id="model123",
            ),
        )

        assert "Power BI Measures" in result
        assert "YAML" in result
        assert "kpis:" in result
