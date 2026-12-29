"""MeasureConversionPipelineSchema fields and defaults."""

from unittest.mock import patch

from src.services.tools.measure_conversion_pipeline_tool import (
    MeasureConversionPipelineSchema,
    MeasureConversionPipelineTool,
)


class TestMeasureConversionPipelineSchema:
    """Tests for MeasureConversionPipelineSchema Pydantic model"""

    def test_schema_initialization_powerbi_minimal(self):
        """Test schema with minimal Power BI parameters"""
        schema = MeasureConversionPipelineSchema(
            inbound_connector="powerbi",
            powerbi_semantic_model_id="model123",
            powerbi_group_id="workspace456",
        )

        assert schema.inbound_connector == "powerbi"
        assert schema.powerbi_semantic_model_id == "model123"
        assert schema.powerbi_group_id == "workspace456"
        # credentials come from the tool configuration only, never the LLM
        for field in ("powerbi_tenant_id", "powerbi_client_secret", "powerbi_password"):
            assert field not in MeasureConversionPipelineSchema.model_fields
        assert schema.outbound_format is None  # Optional
        assert schema.sql_dialect == "databricks"  # default

    def test_schema_initialization_yaml_minimal(self):
        """Test schema with minimal YAML parameters"""
        schema = MeasureConversionPipelineSchema(
            inbound_connector="yaml", yaml_content="version: 0.1\nkpis: []"
        )

        assert schema.inbound_connector == "yaml"
        assert schema.yaml_content == "version: 0.1\nkpis: []"
        assert "yaml_file_path" not in MeasureConversionPipelineSchema.model_fields

    def test_schema_initialization_all_powerbi_parameters(self):
        """Test schema with all Power BI parameters"""
        schema = MeasureConversionPipelineSchema(
            inbound_connector="powerbi",
            powerbi_semantic_model_id="model123",
            powerbi_group_id="workspace456",
            powerbi_info_table_name="Custom Measures",
            powerbi_include_hidden=True,
            powerbi_filter_pattern="Sales.*",
            outbound_format="sql",
            sql_dialect="postgresql",
            sql_include_comments=True,
            sql_process_structures=True,
            definition_name="test_conversion",
        )

        assert schema.powerbi_info_table_name == "Custom Measures"
        assert schema.powerbi_include_hidden is True
        assert schema.powerbi_filter_pattern == "Sales.*"
        assert schema.outbound_format == "sql"
        assert schema.sql_dialect == "postgresql"

    def test_schema_initialization_uc_metrics_parameters(self):
        """Test schema with UC Metrics parameters"""
        schema = MeasureConversionPipelineSchema(
            inbound_connector="yaml",
            yaml_content="test",
            outbound_format="uc_metrics",
            uc_catalog="analytics",
            uc_schema="metrics",
            uc_process_structures=True,
        )

        assert schema.outbound_format == "uc_metrics"
        assert schema.uc_catalog == "analytics"
        assert schema.uc_schema == "metrics"
        assert schema.uc_process_structures is True


def test_unconfigured_inbound_connector_defaults_to_powerbi():
    """A configuration holding inbound_connector=None used to fail with
    "Unsupported inbound_connector 'None'" instead of applying the default."""
    tool = MeasureConversionPipelineTool(
        inbound_connector=None,
        outbound_format=None,
        powerbi_semantic_model_id="D",
        powerbi_group_id="W",
        powerbi_access_token="t",
    )
    with patch.object(tool._pipeline, "execute") as execute:
        execute.return_value = {"success": False, "errors": ["stop"]}
        result = tool.run()
    assert "Unsupported" not in result
    assert execute.call_args.kwargs["outbound_format"].value == "dax"
